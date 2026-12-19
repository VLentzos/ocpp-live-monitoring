#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
simulator.py  -  EV charging station simulator, speaking OCPP-J over WebSocket.

Simulates one or more charge points connecting to a Central System (our
monitor_server.py) and sending a realistic message sequence: BootNotification,
Heartbeat, Authorize, StartTransaction, periodic MeterValues during a charging
session, StopTransaction, and StatusNotification.

A subset of stations can be flagged to misbehave, each mirroring one of the
monitor's detection rules - useful for demonstrating that the anomaly
detection actually works, the same way generate_logs.py plants attack
episodes for the MISP pipeline.

Standard library only - no third-party dependencies.

Usage:
    python3 simulator.py --host localhost --port 9000 --stations 8
    python3 simulator.py --host localhost --port 9000 --stations 10 \
        --misbehave-fraction 0.4 --duration 180
"""
import argparse, json, random, threading, time
import urllib.request, urllib.error
from datetime import datetime, timezone

import ws_common as ws

MISBEHAVIOURS = [
    "unauthorized_start", "meter_spike", "meter_regression",
    "frozen_meter", "rapid_cycle", "recurring_fault", "frequent_reboot",
]


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class Station:
    """One simulated charge point on its own connection/thread."""

    def __init__(self, cp_id, host, port, misbehave=None, session_seconds=30,
                use_tls=False, verify_tls=True, ca_file=None, password=None,
                transport="ws", api_url=None):
        self.cp_id = cp_id
        self.host, self.port = host, port
        self.misbehave = misbehave
        self.session_seconds = session_seconds
        self.use_tls, self.verify_tls, self.ca_file = use_tls, verify_tls, ca_file
        self.password = password
        self.transport = transport   # "ws" (Direct OCPP) or "api" (Log Forwarding)
        self.api_url = api_url
        self._next_id = 0
        self.sock = self.reader = None

    def _call(self, action, payload):
        if self.transport == "api":
            return self._api_call(action, payload)
        return self._ws_call(action, payload)

    def _ws_call(self, action, payload):
        """Send an OCPP CALL over the live WebSocket connection and wait for
        the CALLRESULT (ignored beyond basic parsing - this is a simulator,
        not a strict conformance client)."""
        self._next_id += 1
        unique_id = f"{self.cp_id}-{self._next_id}"
        msg = json.dumps([2, unique_id, action, payload])
        self.sock.sendall(ws.encode_frame(msg, mask=True))
        try:
            opcode, data = ws.read_frame(self.reader)
            if opcode == 0x1:
                parsed = json.loads(data.decode("utf-8"))
                # CALLRESULT is [3, uniqueId, payload] - we want just the payload
                if isinstance(parsed, list) and len(parsed) >= 3 and parsed[0] == 3:
                    return parsed[2]
        except Exception:
            pass
        return {}

    def _api_call(self, action, payload):
        """Send the same OCPP event as one POST /api/ingest instead of over a
        live WebSocket - this is the Log Forwarding path, as if an external
        platform were relaying its own captured OCPP traffic to us."""
        body = json.dumps({"cp_id": self.cp_id, "action": action, "payload": payload}).encode("utf-8")
        req = urllib.request.Request(self.api_url.rstrip("/") + "/api/ingest",
                                     data=body, method="POST",
                                     headers={"Content-Type": "application/json"})
        if self.password is not None:
            req.add_header("Authorization", f"Bearer {self.password}")
        try:
            with urllib.request.urlopen(req, timeout=10) as r:
                parsed = json.loads(r.read().decode("utf-8"))
            results = parsed.get("results", [])
            if results and results[0].get("accepted"):
                return results[0].get("result", {})
        except urllib.error.HTTPError as ex:
            print(f"[{self.cp_id}] /api/ingest {action} rejected: HTTP {ex.code}")
        except Exception as ex:
            print(f"[{self.cp_id}] /api/ingest {action} failed: {ex}")
        return {}

    def connect(self):
        if self.transport == "api":
            return  # stateless HTTP - nothing to open ahead of time
        path = f"/ocpp/{self.cp_id}"
        self.sock, self.reader = ws.client_connect(
            self.host, self.port, path,
            use_tls=self.use_tls, verify=self.verify_tls, ca_file=self.ca_file,
            username=self.cp_id if self.password is not None else None,
            password=self.password)

    def boot(self):
        self._call("BootNotification", {
            "chargePointVendor": "SimuCharge",
            "chargePointModel": random.choice(["AC22", "DC50", "DC150"]),
        })

    def heartbeat(self):
        self._call("Heartbeat", {})

    def status_notification(self, status="Available", error_code="NoError"):
        self._call("StatusNotification", {
            "connectorId": 1, "status": status, "errorCode": error_code,
            "timestamp": now_iso(),
        })

    def charging_session(self, id_tag, target_wh, skip_authorize=False):
        """Authorize -> StartTransaction -> MeterValues... -> StopTransaction,
        returning the final energy delivered (Wh)."""
        if not skip_authorize:
            self._call("Authorize", {"idTag": id_tag})

        res = self._call("StartTransaction", {
            "connectorId": 1, "idTag": id_tag, "meterStart": 0,
            "timestamp": now_iso(),
        })
        self.status_notification("Charging")

        steps = max(5, self.session_seconds // 4)
        energy = 0.0
        step_wh = target_wh / steps
        for i in range(steps):
            time.sleep(self.session_seconds / steps)

            if self.misbehave == "meter_spike" and i == steps // 2:
                energy += step_wh * 40  # implausible jump
            elif self.misbehave == "meter_regression" and i == steps // 2:
                energy = max(0, energy - step_wh * 3)  # goes backwards
            elif self.misbehave == "frozen_meter" and i >= steps // 2:
                pass  # energy simply doesn't advance
            else:
                energy += step_wh

            self._call("MeterValues", {
                "connectorId": 1, "transactionId": res.get("transactionId") if res else 0,
                "meterValue": [{
                    "timestamp": now_iso(),
                    "sampledValue": [{"value": f"{energy:.0f}", "unit": "Wh",
                                      "measurand": "Energy.Active.Import.Register"}],
                }],
            })

        self._call("StopTransaction", {
            "transactionId": res.get("transactionId") if res else 0,
            "meterStop": round(energy), "timestamp": now_iso(), "idTag": id_tag,
        })
        self.status_notification("Available")
        return energy

    def run(self, stop_event, duration):
        try:
            self.connect()
            self.boot()
            self.status_notification("Available")
        except Exception as ex:
            print(f"[{self.cp_id}] connect/boot failed: {ex}")
            return

        end_at = time.time() + duration
        last_heartbeat = time.time()
        try:
            if self.misbehave == "frequent_reboot":
                for _ in range(4):
                    if stop_event.is_set():
                        return
                    self.boot()
                    time.sleep(2)

            while time.time() < end_at and not stop_event.is_set():
                if time.time() - last_heartbeat > 25:
                    self.heartbeat()
                    last_heartbeat = time.time()

                if self.misbehave == "recurring_fault":
                    for _ in range(4):
                        self.status_notification("Faulted", "GroundFailure")
                        time.sleep(1.5)
                    time.sleep(3)
                    continue

                id_tag = f"TAG-{random.randint(1000, 9999)}"
                target_wh = random.uniform(4000, 22000)
                skip_auth = self.misbehave == "unauthorized_start"
                self.charging_session(id_tag, target_wh, skip_authorize=skip_auth)

                if self.misbehave == "rapid_cycle":
                    time.sleep(1)  # immediately start again -> flagged as rapid cycling
                else:
                    time.sleep(random.uniform(15, 25))  # clearly above RAPID_CYCLE_WINDOW_S
        except (ConnectionError, OSError) as ex:
            print(f"[{self.cp_id}] connection lost: {ex}")
        finally:
            try:
                self.sock.close()
            except Exception:
                pass


def main():
    ap = argparse.ArgumentParser(description="EV charging station OCPP simulator")
    ap.add_argument("--host", default="localhost")
    ap.add_argument("--port", type=int, default=9000)
    ap.add_argument("--stations", type=int, default=6)
    ap.add_argument("--misbehave-fraction", type=float, default=0.3,
                    help="fraction of stations that exhibit an anomalous pattern")
    ap.add_argument("--duration", type=int, default=120, help="run time in seconds")
    ap.add_argument("--session-seconds", type=int, default=25,
                    help="simulated duration of one charging session")
    ap.add_argument("--seed", type=int, default=None)
    ap.add_argument("--auth-token", default=None,
                    help="shared secret to authenticate with (matches the server's --auth-token)")
    ap.add_argument("--auth-file", default=None,
                    help="JSON file mapping cp_id -> per-station token (matches the server's)")
    ap.add_argument("--tls", action="store_true", help="connect over wss://")
    ap.add_argument("--insecure-skip-verify", action="store_true",
                    help="skip TLS certificate verification (self-signed/local testing only)")
    ap.add_argument("--ca-file", default=None, help="CA bundle to verify the server's certificate")
    ap.add_argument("--transport", choices=["ws", "api"], default="ws",
                    help="'ws' = Direct OCPP over WebSocket (default), "
                         "'api' = Log Forwarding via POST /api/ingest, as if an "
                         "external platform were relaying its own captured OCPP traffic")
    ap.add_argument("--api-url", default="http://localhost:8090",
                    help="base URL of the monitor's HTTP dashboard/API, used when --transport api")
    a = ap.parse_args()

    if a.seed is not None:
        random.seed(a.seed)

    tokens = None
    if a.auth_file:
        with open(a.auth_file, encoding="utf-8") as fh:
            tokens = json.load(fh)

    n_bad = round(a.stations * a.misbehave_fraction)
    bad_indices = set(random.sample(range(a.stations), min(n_bad, a.stations)))
    stop_event = threading.Event()
    threads = []

    print(f"Starting {a.stations} simulated stations via "
          f"{'Log Forwarding (/api/ingest)' if a.transport=='api' else 'Direct OCPP (WebSocket)'} "
          f"({len(bad_indices)} with an injected anomaly) for {a.duration}s...")
    for i in range(a.stations):
        cp_id = f"CP-{i+1:03d}"
        misbehave = random.choice(MISBEHAVIOURS) if i in bad_indices else None
        if misbehave:
            print(f"  {cp_id}: {misbehave}")
        password = tokens.get(cp_id) if tokens is not None else a.auth_token
        st = Station(cp_id, a.host, a.port, misbehave=misbehave,
                     session_seconds=a.session_seconds,
                     use_tls=a.tls, verify_tls=not a.insecure_skip_verify,
                     ca_file=a.ca_file, password=password,
                     transport=a.transport, api_url=a.api_url)
        t = threading.Thread(target=st.run, args=(stop_event, a.duration), daemon=True)
        threads.append(t)
        t.start()
        time.sleep(0.15)  # stagger connections

    try:
        for t in threads:
            t.join()
    except KeyboardInterrupt:
        stop_event.set()
    print("All simulated stations finished.")


if __name__ == "__main__":
    main()
