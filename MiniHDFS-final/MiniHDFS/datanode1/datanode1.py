#!/usr/bin/env python3
import os
import socket
import threading
import time
import hashlib
import sys

# Configuration (edit if required)
DATANODE_NAME = "datanode1"
HOST = "0.0.0.0"
PORT = 5001             # datanode1 port
NAMENODE_HOST = "172.24.140.228"
HEARTBEAT_PORT = 5010
STORAGE_DIR = os.path.join(os.path.dirname(__file__), "storage")
os.makedirs(STORAGE_DIR, exist_ok=True)

HEARTBEAT_INTERVAL = 5
RECV_BUFFER = 64 * 1024   # 64 KB
SOCKET_TIMEOUT = 60       # seconds for chunk transfers (generous)

def log(msg):
    print(f"[{DATANODE_NAME}] {msg}")

def checksum(data: bytes) -> str:
    return hashlib.md5(data).hexdigest()

# Read bytes until newline. Return (header_line_bytes_without_newline, remaining_bytes_after_newline)
def recv_header_and_initial(conn, timeout=10):
    conn.settimeout(timeout)
    buf = bytearray()
    while b'\n' not in buf:
        part = conn.recv(4096)
        if not part:
            break
        buf.extend(part)
    if not buf:
        return None, b''
    header_line, sep, rest = bytes(buf).partition(b'\n')
    return header_line, rest

def handle_store(conn, header_parts, initial_payload):
    """
    header_parts: ['STORE', chunk_name, size]
    initial_payload: bytes that followed the header in the same recv (may be b'')
    """
    try:
        chunk_name = header_parts[1]
        total_size = int(header_parts[2])
    except Exception as e:
        conn.sendall(b"ERROR|BadHeader\n")
        log(f"STORE bad header: {header_parts} ({e})")
        return

    path = os.path.join(STORAGE_DIR, chunk_name)
    received = 0
    try:
        with open(path, "wb") as f:
            # Write any initial payload that was read together with header
            if initial_payload:
                to_write = initial_payload[:total_size]
                f.write(to_write)
                received += len(to_write)

            # Read remaining bytes
            while received < total_size:
                chunk = conn.recv(min(RECV_BUFFER, total_size - received))
                if not chunk:
                    break
                f.write(chunk)
                received += len(chunk)

        if received == total_size:
            conn.sendall(b"STORED\n")
            log(f"✓ Stored {chunk_name} ({total_size} bytes)")
        else:
            conn.sendall(b"ERROR|Incomplete\n")
            log(f"⚠ Incomplete store {chunk_name}: {received}/{total_size}")
    except Exception as e:
        try: conn.sendall(f"ERROR|{e}\n".encode())
        except: pass
        log(f"❌ STORE exception: {e}")

def handle_get(conn, header_parts, initial_payload):
    """Serve chunk: send header OK|<size>\n then raw bytes"""
    try:
        chunk_name = header_parts[1]
    except:
        conn.sendall(b"ERROR|BadHeader\n")
        return

    path = os.path.join(STORAGE_DIR, chunk_name)
    if not os.path.exists(path):
        conn.sendall(b"ERROR|Missing\n")
        log(f"GET missing {chunk_name}")
        return

    size = os.path.getsize(path)
    try:
        conn.sendall(f"OK|{size}\n".encode())
        with open(path, "rb") as f:
            while True:
                b = f.read(RECV_BUFFER)
                if not b:
                    break
                conn.sendall(b)
        log(f"📤 Sent {chunk_name} ({size})")
    except Exception as e:
        log(f"❌ GET failed {chunk_name}: {e}")

def handle_delete(conn, header_parts, initial_payload):
    try:
        chunk_name = header_parts[1]
    except:
        conn.sendall(b"ERROR|BadHeader\n"); return
    path = os.path.join(STORAGE_DIR, chunk_name)
    if os.path.exists(path):
        try:
            os.remove(path)
            conn.sendall(b"DELETED\n")
            log(f"Deleted {chunk_name}")
        except Exception as e:
            conn.sendall(f"ERROR|{e}\n".encode())
            log(f"Delete error {e}")
    else:
        conn.sendall(b"ERROR|NotFound\n")

def handle_connection(conn, addr):
    try:
        header_line, initial = recv_header_and_initial(conn, timeout=10)
        if not header_line:
            conn.close(); return
        header_str = header_line.decode(errors="ignore").strip()
        parts = header_str.split("|")
        cmd = parts[0].upper()
        if cmd == "STORE":
            handle_store(conn, parts, initial)
        elif cmd == "GET":
            # GET won't have payload, but initial might be garbage — ignore it
            handle_get(conn, parts, initial)
        elif cmd == "DELETE":
            handle_delete(conn, parts, initial)
        else:
            conn.sendall(b"ERROR|Unknown\n")
    except Exception as e:
        log(f"Connection handler error: {e}")
    finally:
        try: conn.close()
        except: pass

def heartbeat_thread():
    while True:
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(3)
            s.connect((NAMENODE_HOST, HEARTBEAT_PORT))
            s.sendall(f"{DATANODE_NAME}\n".encode())   # newline-terminated heartbeat
            s.close()
        except Exception as e:
            log(f"Heartbeat failed: {e}")
        time.sleep(HEARTBEAT_INTERVAL)

def listener():
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind((HOST, PORT))
    s.listen(50)
    log(f"Listening on {HOST}:{PORT}")
    while True:
        conn, addr = s.accept()
        t = threading.Thread(target=handle_connection, args=(conn, addr), daemon=True)
        t.start()

if __name__ == "__main__":
    log("Starting datanode...")
    threading.Thread(target=heartbeat_thread, daemon=True).start()
    listener()
