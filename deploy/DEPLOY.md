# Deploying to a public server (customer-facing demo)

This turns the local demo into something safe to put a real domain and a
customer in front of. It assumes a Linux server with SSH access and a
domain (or subdomain) you can point at it.

## What changed to make this possible

- **Persistence**: integrations, alerts, events, and NIS2 drafts are now
  mirrored to a small SQLite file (`ocpp_monitor.db`) and reloaded on
  startup, so a restart no longer wipes the data a customer is looking at.
  Disable with `--no-persist` if you ever want a throwaway local demo again.
- Everything else (the app itself) is unchanged.

## Steps

1. **Copy the app to the server** (from your machine, via `scp`/`rsync`, or
   `git clone` if the server can reach GitHub):
   ```
   rsync -av --exclude __pycache__ --exclude '*.db' \
       ocpp-monitor/ user@server:/opt/ocpp-monitor/
   ```

2. **Create a dedicated, unprivileged user** to run it as (never run a
   public-facing service as root or your own login):
   ```
   sudo useradd --system --home /opt/ocpp-monitor --shell /usr/sbin/nologin ocpp
   sudo chown -R ocpp:ocpp /opt/ocpp-monitor
   ```

3. **Set the admin/station token.** This is the single shared secret that
   authorizes every admin action (add integration, escalate an alert, mark
   an event solved, generate a NIS2 draft) and every OCPP station
   connection. Generate a fresh one for this deployment - do not reuse one
   from a chat, a doc, or a previous demo:
   ```
   python3 -c "import secrets; print(secrets.token_urlsafe(32))"
   ```
   Put it in `/opt/ocpp-monitor/ocpp-monitor.env` (copy
   `deploy/ocpp-monitor.env.example`, fill in the value, `chmod 600` it, own
   it by `ocpp:ocpp`). This file must never be committed to git or pasted
   into chat.

4. **Install the systemd service** so it survives crashes and reboots:
   ```
   sudo cp /opt/ocpp-monitor/deploy/ocpp-monitor.service /etc/systemd/system/
   sudo systemctl daemon-reload
   sudo systemctl enable --now ocpp-monitor
   sudo systemctl status ocpp-monitor
   ```

5. **Point nginx + a real TLS certificate at it.** The dashboard listens
   only on `127.0.0.1:8090` (set in the systemd unit) - nginx is what the
   public internet actually talks to:
   ```
   sudo apt install nginx certbot python3-certbot-nginx
   sudo cp /opt/ocpp-monitor/deploy/nginx-ocpp-monitor.conf \
       /etc/nginx/sites-available/ocpp-monitor
   # edit server_name in that file to the real domain first
   sudo ln -s /etc/nginx/sites-available/ocpp-monitor /etc/nginx/sites-enabled/
   sudo nginx -t && sudo systemctl reload nginx
   sudo certbot --nginx -d monitor.yourdomain.com
   ```

6. **Point DNS** for `monitor.yourdomain.com` (an A record) at the server's
   public IP, if not done already.

7. **Verify**: open `https://monitor.yourdomain.com` in a browser. You
   should see the company-picker landing page over a real padlock/HTTPS.

## After this, day to day

- Logs: `journalctl -u ocpp-monitor -f`
- Restart after an update: `sudo systemctl restart ocpp-monitor`
- The SQLite file at `/opt/ocpp-monitor/ocpp_monitor.db` is the durable
  state - back it up if you want to be able to restore a demo exactly as a
  customer last saw it.

## What this deliberately does NOT cover yet

- Multiple concurrent customer-facing accounts/logins for the dashboard
  itself (right now, one shared admin token; anyone with the link and no
  token can still view the dashboard read-only, since only admin actions
  are gated). If you want the dashboard itself behind a login, say so and
  that's a separate, scoped piece of work.
- High-throughput/multi-instance scaling - this is a single process, which
  is the right size for a demo/small customer, not for heavy production
  traffic.
