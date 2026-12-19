# Minimal image - standard library only, no build step needed.
FROM python:3.12-slim
WORKDIR /app
COPY ws_common.py monitor_server.py simulator.py ./
COPY static/ ./static/

# Secrets go in via environment variables at runtime, not baked into the
# image or the command line (avoids leaking into `docker inspect`/`ps`):
#   docker run -e OCPP_AUTH_TOKEN=<secret> -p 9000:9000 -p 8090:8090 <image>
# For TLS, mount a cert/key and add --tls --cert /certs/cert.pem --key /certs/key.pem
# to CMD, or override CMD entirely.

EXPOSE 9000 8090
CMD ["python3", "monitor_server.py", "--ws-host", "0.0.0.0", "--ws-port", "9000", \
     "--http-host", "0.0.0.0", "--http-port", "8090"]
