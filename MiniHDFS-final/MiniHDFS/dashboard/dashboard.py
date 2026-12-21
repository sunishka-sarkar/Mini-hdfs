#!/usr/bin/env python3
import os
import json
import socket
import time
from io import BytesIO
from flask import Flask, render_template, request, redirect, url_for, send_file, flash
from werkzeug.utils import secure_filename

# --- Config (prefer pulling from common.config if available) ---
try:
    import sys
    sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    from common.config import NAMENODE_HOST, NAMENODE_PORT
except Exception:
    NAMENODE_HOST = os.environ.get("NN_HOST", "127.0.0.1")
    NAMENODE_PORT = int(os.environ.get("NN_PORT", "5000"))

DASHBOARD_HOST = "0.0.0.0"
DASHBOARD_PORT = 8000

RECV_BUFFER = 64 * 1024  # 64 KB
TIMEOUT_SHORT = 8
TIMEOUT_LONG = 120

UPLOAD_FOLDER = os.path.join(os.path.dirname(__file__), "uploads")
os.makedirs(UPLOAD_FOLDER, exist_ok=True)

app = Flask(__name__, template_folder="templates", static_folder="static")
app.secret_key = "mini_hdfs_dashboard_secret"


# ---- Utilities ----
def format_bytes(size: int) -> str:
    try:
        size = float(size)
    except Exception:
        return "0 B"
    for unit in ["B", "KB", "MB", "GB", "TB", "PB"]:
        if size < 1024.0:
            return f"{size:.2f} {unit}"
        size /= 1024.0
    return f"{size:.2f} EB"

# Make it available inside Jinja templates
app.jinja_env.globals.update(format_bytes=format_bytes)


def _recv_all_json(sock: socket.socket) -> dict:
    """Receive until remote closes; parse JSON."""
    chunks = []
    while True:
        part = sock.recv(RECV_BUFFER)
        if not part:
            break
        chunks.append(part)
    raw = b"".join(chunks)
    if not raw:
        return {}
    return json.loads(raw.decode())


# ---- RPC helpers to Namenode (ALWAYS end headers with '\n') ----
def fetch_metadata() -> dict:
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(TIMEOUT_SHORT)
        s.connect((NAMENODE_HOST, NAMENODE_PORT))
        s.sendall(b"METADATA\n")   # <-- newline critical
        data = _recv_all_json(s)
        s.close()
        return data
    except Exception as e:
        print(f"[Dashboard] ❌ Metadata fetch failed: {e}")
        return {}

def fetch_health() -> dict:
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(TIMEOUT_SHORT)
        s.connect((NAMENODE_HOST, NAMENODE_PORT))
        s.sendall(b"HEALTH\n")   # <-- newline critical
        payload = s.recv(RECV_BUFFER)
        s.close()
        return json.loads(payload.decode()) if payload else {}
    except Exception as e:
        print(f"[Dashboard] ❌ Health fetch failed: {e}")
        return {}

def upload_via_namenode(filename: str, path: str, size: int) -> str:
    """Send UPLOAD header + binary body; return server ACK text."""
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(TIMEOUT_LONG)
        s.connect((NAMENODE_HOST, NAMENODE_PORT))
        header = f"UPLOAD|{filename}|{size}\n"  # <-- newline critical
        s.sendall(header.encode())

        with open(path, "rb") as f:
            while True:
                chunk = f.read(RECV_BUFFER)
                if not chunk:
                    break
                s.sendall(chunk)

        # wait for ack
        s.settimeout(30)
        ack = s.recv(1024).decode(errors="ignore")
        s.close()
        return ack or "ERROR: No response"
    except Exception as e:
        return f"ERROR: {e}"

def download_via_namenode(filename: str) -> bytes:
    """Send DOWNLOAD header; return full file bytes (binary-safe)."""
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.settimeout(TIMEOUT_LONG)
    s.connect((NAMENODE_HOST, NAMENODE_PORT))
    s.sendall(f"DOWNLOAD|{filename}\n".encode())  # newline critical

    # Read header until newline (robust)
    header_bytes = b''
    while b'\n' not in header_bytes:
        part = s.recv(64)
        if not part:
            break
        header_bytes += part

    header_line, _, initial_data = header_bytes.partition(b'\n')
    header_str = header_line.decode(errors="ignore").strip()

    if not header_str.startswith("OK|"):
        s.close()
        raise RuntimeError(header_str or "ERROR: invalid header")

    try:
        size = int(header_str.split("|")[1])
    except Exception:
        s.close()
        raise RuntimeError(f"Bad header: {header_str}")

    data = bytearray()
    if initial_data:
        data.extend(initial_data[:size])

    while len(data) < size:
        part = s.recv(min(RECV_BUFFER, size - len(data)))
        if not part:
            break
        data.extend(part)

    s.close()

    if len(data) != size:
        raise RuntimeError(f"Incomplete download ({len(data)}/{size})")

    return bytes(data)
    
# ---- Routes ----
@app.route("/")
def home():
    metadata = fetch_metadata()
    health = fetch_health()
    return render_template("index.html", metadata=metadata, health=health,
                           namenode=f"{NAMENODE_HOST}:{NAMENODE_PORT}")

@app.route("/upload", methods=["POST"])
def upload_file():
    if "file" not in request.files:
        flash("No file selected.", "error")
        return redirect(url_for("home"))

    f = request.files["file"]
    if f.filename == "":
        flash("Invalid filename.", "error")
        return redirect(url_for("home"))

    filename = secure_filename(f.filename)
    tmp_path = os.path.join(UPLOAD_FOLDER, filename)
    f.save(tmp_path)
    size = os.path.getsize(tmp_path)

    flash(f"Uploading {filename} ({format_bytes(size)}) to Namenode…", "info")
    resp = upload_via_namenode(filename, tmp_path, size)

    try:
        os.remove(tmp_path)
    except Exception:
        pass

    if resp.strip() == "FILE_RECEIVED":
        flash(f"✅ Upload accepted by Namenode for processing: {filename}", "success")
    else:
        flash(f"❌ Upload failed: {resp}", "error")

    return redirect(url_for("home"))

@app.route("/download/<filename>")
def download_file(filename):
    try:
        data = download_via_namenode(filename)
        return send_file(BytesIO(data), as_attachment=True, download_name=filename)
    except Exception as e:
        flash(str(e), "error")
        return redirect(url_for("home"))

@app.route("/refresh")
def refresh():
    return redirect(url_for("home"))

if __name__ == "__main__":
    print("=" * 60)
    print("🌐 Mini HDFS Dashboard")
    print(f"🔗 Namenode: {NAMENODE_HOST}:{NAMENODE_PORT}")
    print("=" * 60)
    app.run(host=DASHBOARD_HOST, port=DASHBOARD_PORT, debug=True)
