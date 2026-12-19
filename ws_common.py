# -*- coding: utf-8 -*-
"""
ws_common.py  -  Minimal WebSocket protocol helpers (RFC 6455).

Standard library only - no third-party dependencies, consistent with the
rest of this project. Implements just enough of the protocol for OCPP-over-
WebSocket: the opening handshake (with optional HTTP Basic Auth and optional
TLS), and text-frame send/receive, for both a client (the charging-station
simulator) and a server (the monitor). This is not a general-purpose
WebSocket library.
"""
import base64, hashlib, os, ssl, struct, socket

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
MAX_FRAME_BYTES = 1_000_000  # reject absurdly large claimed frame lengths


class SocketReader:
    """Buffered reader over a raw socket. HTTP header parsing and WebSocket
    frame parsing share this single buffer, so there is no double-buffering
    pitfall from mixing socket.recv() with a separate file-like wrapper."""

    def __init__(self, sock):
        self.sock = sock
        self.buf = b""

    def _fill(self, n=4096):
        chunk = self.sock.recv(n)
        if not chunk:
            raise ConnectionError("socket closed by peer")
        self.buf += chunk

    def read_line(self):
        while b"\r\n" not in self.buf:
            self._fill()
        line, self.buf = self.buf.split(b"\r\n", 1)
        return line

    def read_exact(self, n):
        while len(self.buf) < n:
            self._fill()
        data, self.buf = self.buf[:n], self.buf[n:]
        return data


def accept_key(client_key):
    digest = hashlib.sha1((client_key + WS_GUID).encode("utf-8")).digest()
    return base64.b64encode(digest).decode("ascii")


def read_http_headers(reader):
    """Read a request/response line + headers block. Returns (first_line, headers)."""
    first = reader.read_line().decode("latin-1")
    headers = {}
    while True:
        line = reader.read_line()
        if not line:
            break
        k, _, v = line.decode("latin-1").partition(":")
        headers[k.strip().lower()] = v.strip()
    return first, headers


def encode_frame(text, mask=False):
    """Encode one text frame. Clients MUST mask; servers MUST NOT."""
    payload = text.encode("utf-8")
    length = len(payload)
    out = bytearray()
    out.append(0x81)  # FIN=1, opcode=0x1 (text)
    if length < 126:
        out.append((0x80 if mask else 0) | length)
    elif length < 65536:
        out.append((0x80 if mask else 0) | 126)
        out += struct.pack(">H", length)
    else:
        out.append((0x80 if mask else 0) | 127)
        out += struct.pack(">Q", length)
    if mask:
        key = os.urandom(4)
        out += key
        payload = bytes(b ^ key[i % 4] for i, b in enumerate(payload))
    out += payload
    return bytes(out)


def read_frame(reader):
    """Read one frame. Returns (opcode, payload_bytes), or (None, None) on close."""
    hdr = reader.read_exact(2)
    b0, b1 = hdr[0], hdr[1]
    opcode = b0 & 0x0F
    masked = bool(b1 & 0x80)
    length = b1 & 0x7F
    if length == 126:
        length = struct.unpack(">H", reader.read_exact(2))[0]
    elif length == 127:
        length = struct.unpack(">Q", reader.read_exact(8))[0]
    if length > MAX_FRAME_BYTES:
        raise ConnectionError(f"frame too large ({length} bytes) - rejected")
    mask_key = reader.read_exact(4) if masked else None
    payload = reader.read_exact(length) if length else b""
    if masked:
        payload = bytes(b ^ mask_key[i % 4] for i, b in enumerate(payload))
    if opcode == 0x8:  # close frame
        return None, None
    return opcode, payload


def client_connect(host, port, path, timeout=10, use_tls=False, verify=True,
                   ca_file=None, username=None, password=None):
    """Perform the client-side opening handshake. Returns (sock, reader).

    If use_tls is set, the raw TCP socket is wrapped with TLS before any HTTP
    bytes are sent (wss://). If username/password are given, an HTTP Basic
    Authorization header is sent with the handshake request - this is how a
    charging station authenticates itself to the central system.
    """
    sock = socket.create_connection((host, port), timeout=timeout)
    if use_tls:
        if verify:
            ctx = ssl.create_default_context(cafile=ca_file)
        else:
            ctx = ssl._create_unverified_context()  # explicit opt-out, self-signed/demo use
        sock = ctx.wrap_socket(sock, server_hostname=host)

    key = base64.b64encode(os.urandom(16)).decode("ascii")
    headers = [f"GET {path} HTTP/1.1",
               f"Host: {host}:{port}",
               "Upgrade: websocket",
               "Connection: Upgrade",
               f"Sec-WebSocket-Key: {key}",
               "Sec-WebSocket-Version: 13"]
    if username is not None:
        cred = base64.b64encode(f"{username}:{password or ''}".encode("utf-8")).decode("ascii")
        headers.append(f"Authorization: Basic {cred}")
    req = "\r\n".join(headers) + "\r\n\r\n"
    sock.sendall(req.encode("ascii"))

    reader = SocketReader(sock)
    status_line, headers_resp = read_http_headers(reader)
    if " 101 " not in (" " + status_line):
        raise ConnectionError(f"WebSocket handshake failed: {status_line}")
    if headers_resp.get("sec-websocket-accept") != accept_key(key):
        raise ConnectionError("WebSocket handshake: Sec-WebSocket-Accept mismatch")
    return sock, reader


def server_handshake(raw_sock, check_auth=None):
    """Perform the server-side opening handshake on an accepted connection.

    If check_auth is given, it is called as check_auth(username, password,
    path) -> bool; a False/exception result sends 401 and raises
    ConnectionError("unauthorized"). Returns (reader, path, username).
    """
    reader = SocketReader(raw_sock)
    first_line, headers = read_http_headers(reader)
    parts = first_line.split()
    path = parts[1] if len(parts) >= 2 else "/"
    key = headers.get("sec-websocket-key")
    if not key or "websocket" not in headers.get("upgrade", "").lower():
        raise ConnectionError("not a WebSocket upgrade request")

    username = None
    if check_auth is not None:
        auth_header = headers.get("authorization", "")
        ok = False
        if auth_header.lower().startswith("basic "):
            try:
                decoded = base64.b64decode(auth_header[6:]).decode("utf-8")
                username, _, password = decoded.partition(":")
                ok = bool(check_auth(username, password, path))
            except Exception:
                ok = False
        if not ok:
            resp = ("HTTP/1.1 401 Unauthorized\r\n"
                    'WWW-Authenticate: Basic realm="ocpp"\r\n'
                    "Connection: close\r\n\r\n")
            try:
                raw_sock.sendall(resp.encode("ascii"))
            except OSError:
                pass
            raise ConnectionError(f"unauthorized (username={username!r})")

    resp = ("HTTP/1.1 101 Switching Protocols\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Accept: {accept_key(key)}\r\n\r\n")
    raw_sock.sendall(resp.encode("ascii"))
    return reader, path, username


def make_server_ssl_context(certfile, keyfile):
    """Build a TLS server context for wss://. Requires a cert+key pair - see
    README for how to generate a self-signed one for local testing."""
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(certfile=certfile, keyfile=keyfile)
    return ctx
