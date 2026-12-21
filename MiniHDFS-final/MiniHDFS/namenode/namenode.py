#!/usr/bin/env python3
# ~/MiniHDFS/namenode/namenode.py
import socket
import threading
import json
import os
import time
import hashlib
import shutil
import sys

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from common.config import (
    NAMENODE_HOST, NAMENODE_PORT, DATANODES,
    HEARTBEAT_PORT, HEARTBEAT_INTERVAL, HEARTBEAT_TIMEOUT,
    CHUNK_SIZE, REPLICATION_FACTOR, RECV_BUFFER_SIZE
)

# Configuration and Paths
METADATA_FILE = 'namenode/metadata/metadata.json'
FSIMAGE_PATH = 'namenode/metadata/fsimage.json'
CHECKPOINT_INTERVAL = 60
REPLICA_SWEEP_INTERVAL = 20
STORE_CONNECT_TIMEOUT = 60
RETRIEVE_CONNECT_TIMEOUT = 60
SEND_THROTTLE_SLEEP = 0.001

# Globals
node_health = {k: {'last_heartbeat': time.time(), 'status': 'Dead'}
               for k in DATANODES.keys()}
health_lock = threading.Lock()
metadata_lock = threading.Lock()

# Ensure directories exist
os.makedirs('namenode/metadata', exist_ok=True)
os.makedirs('namenode/tmp', exist_ok=True)

if not os.path.exists(METADATA_FILE):
    with open(METADATA_FILE, 'w') as f:
        json.dump({}, f, indent=4)

def calculate_checksum(data: bytes) -> str:
    return hashlib.md5(data).hexdigest()

def format_size(bytes_size):
    try:
        bytes_size = float(bytes_size)
        for unit in ['B', 'KB', 'MB', 'GB']:
            if bytes_size < 1024.0:
                return f"{bytes_size:.2f} {unit}"
            bytes_size /= 1024.0
        return f"{bytes_size:.2f} TB"
    except:
        return "0 B"

def handle_client(conn, addr):
    """Handle incoming client connections"""
    try:
        conn.settimeout(30)
        # Read command header up to newline (binary-safe)
        header_bytes = b''
        while b'\n' not in header_bytes:
            part = conn.recv(1024)
            if not part:
                conn.close()
                return
            header_bytes += part

        header_line, _, initial = header_bytes.partition(b'\n')
        header = header_line.decode(errors='ignore')
        parts = header.split('|')
        command = parts[0].strip()
        print(f"[INFO] Received {command} from {addr[0]}:{addr[1]}")

        if command == 'METADATA':
            handle_metadata_request(conn)
        elif command == 'HEALTH':
            handle_health_request(conn)
        elif command == 'UPLOAD':
            filename = parts[1] if len(parts) > 1 else ''
            filesize = int(parts[2]) if len(parts) > 2 else 0
            handle_upload(conn, filename, filesize, initial_data=initial)
        elif command == 'DOWNLOAD':
            filename = parts[1] if len(parts) > 1 else ''
            handle_download(conn, filename)
        elif command == 'LIST':
            handle_list_request(conn)
        elif command == 'DELETE':
            filename = parts[1] if len(parts) > 1 else ''
            handle_delete(conn, filename)
        else:
            conn.send(b'ERROR|Unknown command\n')

    except socket.timeout:
        print(f"[WARN] Client {addr} timed out")
        try:
            conn.send(b'ERROR|Timeout\n')
        except:
            pass
    except Exception as e:
        print(f"[ERROR] handle_client: {e}")
        try:
            conn.send(f'ERROR|{e}\n'.encode())
        except:
            pass
    finally:
        try:
            conn.close()
        except:
            pass

def handle_metadata_request(conn):
    try:
        with metadata_lock:
            with open(METADATA_FILE, 'r') as f:
                metadata = f.read()
        conn.sendall(metadata.encode())
    except Exception as e:
        conn.sendall(json.dumps({"error": str(e)}).encode())

def handle_health_request(conn):
    with health_lock:
        status = {n: info['status'] for n, info in node_health.items()}
    conn.sendall(json.dumps(status).encode())

def handle_list_request(conn):
    try:
        with metadata_lock:
            with open(METADATA_FILE, 'r') as f:
                metadata = json.load(f)
        file_list = list(metadata.keys())
        conn.sendall(json.dumps(file_list).encode())
    except Exception as e:
        conn.sendall(json.dumps({"error": str(e)}).encode())

def handle_upload(conn, filename, filesize, initial_data=b''):
    """Handle file upload - OPTIMIZED for large files"""
    file_path = f'namenode/tmp/{filename}'
    bytes_received = 0

    print(f"[UPLOAD] Starting upload: {filename} ({format_size(filesize)})")

    try:
        conn.settimeout(120)

        with open(file_path, 'wb') as f:
            if initial_data:
                f.write(initial_data)
                bytes_received += len(initial_data)
                print(f"[UPLOAD] Received initial data: {bytes_received} bytes")
           
            while bytes_received < filesize:
                remaining = filesize - bytes_received
                chunk_size = min(RECV_BUFFER_SIZE, remaining)
                chunk = conn.recv(chunk_size)

                if not chunk:
                    raise Exception(f"Connection closed at {bytes_received}/{filesize}")

                f.write(chunk)
                bytes_received += len(chunk)

                if bytes_received % (RECV_BUFFER_SIZE * 10) == 0 or bytes_received == filesize:
                    progress = (bytes_received / filesize) * 100
                    print(f"[UPLOAD] Progress: {progress:.1f}% ({format_size(bytes_received)}/{format_size(filesize)})", end='\r')

        print()
        print(f"[INFO] ✅ Received complete file: {filename}")

        try:
            conn.send(b'FILE_RECEIVED\n')
            print(f"[INFO] Sent acknowledgment to client")
        except Exception as e:
            print(f"[WARN] Could not send acknowledgment: {e}")

        try:
            conn.close()
        except:
            pass

        print(f"[INFO] Starting chunking process...")
        success = split_and_distribute(filename, file_path)

        if success:
            print(f"[SUCCESS] ✅ Upload complete: {filename}")
        else:
            print(f"[ERROR] ❌ Chunking failed: {filename}")

        try:
            if os.path.exists(file_path):
                os.remove(file_path)
        except Exception as e:
            print(f"[WARN] Could not remove temp file: {e}")

    except Exception as e:
        print(f"[ERROR] Upload failed for {filename}: {e}")
        try:
            conn.send(f'ERROR|{e}\n'.encode())
        except:
            pass
        try:
            if os.path.exists(file_path):
                os.remove(file_path)
        except:
            pass

def split_and_distribute(filename, file_path):
    """Split file into chunks and distribute - WITH RETRY"""
    try:
        file_size = os.path.getsize(file_path)
        chunks_info = []

        print(f"[SPLIT] Chunking file: {filename} ({format_size(file_size)})")
        print(f"[SPLIT] Chunk size: {format_size(CHUNK_SIZE)}")

        with open(file_path, 'rb') as f:
            chunk_index = 0
            bytes_processed = 0

            while True:
                chunk_data = f.read(CHUNK_SIZE)
                if not chunk_data:
                    break

                chunk_name = f'{filename}_chunk{chunk_index}'
                checksum = calculate_checksum(chunk_data)

                stored_nodes = store_chunk_with_retry(chunk_name, chunk_data, max_retries=3)

                if not stored_nodes:
                    print(f"[ERROR] ❌ Failed to store {chunk_name} after retries")
                    return False

                chunks_info.append({
                    'name': chunk_name,
                    'size': len(chunk_data),
                    'checksum': checksum,
                    'nodes': stored_nodes,
                    'replicated': len(stored_nodes) >= REPLICATION_FACTOR
                })

                bytes_processed += len(chunk_data)
                progress = (bytes_processed / file_size) * 100
                print(f"[SPLIT] Chunk {chunk_index}: {format_size(len(chunk_data))} → {stored_nodes} ({progress:.1f}%)")

                chunk_index += 1

        with metadata_lock:
            with open(METADATA_FILE, 'r+') as f:
                try:
                    metadata = json.load(f)
                except json.JSONDecodeError:
                    metadata = {}

                metadata[filename] = {
                    'chunks': chunks_info,
                    'total_chunks': len(chunks_info),
                    'total_size': file_size,
                    'upload_time': time.strftime('%Y-%m-%d %H:%M:%S'),
                    'modified': None
                }

                f.seek(0)
                f.truncate()
                json.dump(metadata, f, indent=4)

        print(f"[SUCCESS] ✅ File split into {len(chunks_info)} chunks and metadata saved")
        return True

    except Exception as e:
        print(f"[ERROR] split_and_distribute: {e}")
        import traceback
        traceback.print_exc()
        return False

def store_chunk_with_retry(chunk_name, chunk_data, max_retries=3):
    """Store chunk with retry mechanism"""
    last_stored = []
    for attempt in range(max_retries):
        if attempt > 0:
            print(f"[STORE] Retry {attempt}/{max_retries-1} for {chunk_name}")
            time.sleep(2)

        stored_nodes = store_chunk(chunk_name, chunk_data)

        if len(stored_nodes) >= REPLICATION_FACTOR:
            return stored_nodes
        last_stored = stored_nodes

    if last_stored:
        print(f"[WARN] ⚠ Only {len(last_stored)}/{REPLICATION_FACTOR} replicas for {chunk_name}")
        return last_stored

    return []

def store_chunk(chunk_name, chunk_data):
    """Store chunk on available datanodes"""
    stored_nodes = []

    with health_lock:
        healthy_nodes = [name for name, info in node_health.items()
                        if info['status'] == 'Healthy']

    if not healthy_nodes:
        print(f"[ERROR] ❌ No healthy datanodes available!")
        return []

    print(f"[STORE] Storing {chunk_name} ({format_size(len(chunk_data))}) on {healthy_nodes}")

    for node_name in healthy_nodes:
        if node_name not in DATANODES:
            continue

        if len(stored_nodes) >= REPLICATION_FACTOR:
            break

        host, port = DATANODES[node_name]

        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(STORE_CONNECT_TIMEOUT)
            s.connect((host, port))

            header = f'STORE|{chunk_name}|{len(chunk_data)}\n'
            s.sendall(header.encode())
            time.sleep(SEND_THROTTLE_SLEEP)

            s.sendall(chunk_data)

            s.settimeout(15)
            try:
                ack = s.recv(1024).decode(errors='ignore').strip()
            except:
                ack = ''
            s.close()

            if ack == 'STORED':
                stored_nodes.append(node_name)
                print(f"[STORE] ✅ {chunk_name} → {node_name}")
            else:
                print(f"[STORE] ⚠ {node_name} responded: {ack}")

        except socket.timeout:
            print(f"[ERROR] ⏱ Timeout storing on {node_name}")
            try:
                s.close()
            except:
                pass
        except ConnectionRefusedError:
            print(f"[ERROR] ❌ Connection refused by {node_name}")
            try:
                s.close()
            except:
                pass
        except Exception as e:
            print(f"[ERROR] ❌ Failed to store on {node_name}: {e}")
            try:
                s.close()
            except:
                pass

    return stored_nodes

def handle_download(conn, filename):
    """Handle file download request - binary-safe"""
    try:
        with metadata_lock:
            with open(METADATA_FILE, 'r') as f:
                metadata = json.load(f)

        if filename not in metadata:
            conn.sendall(b'ERROR|File not found\n')
            return

        file_info = metadata[filename]
        chunks_info = file_info['chunks']
        total_size = file_info['total_size']

        print(f"[DOWNLOAD] Retrieving {filename} ({len(chunks_info)} chunks, {format_size(total_size)})")

        # Retrieve all chunks
        file_data = bytearray()
        for i, ch in enumerate(chunks_info):
            chunk_data = retrieve_chunk(ch['name'], ch['nodes'])

            if not chunk_data:
                conn.sendall(b'ERROR|Missing chunk\n')
                print(f"[ERROR] Could not retrieve chunk {ch['name']}")
                return

            # Verify checksum
            if calculate_checksum(chunk_data) != ch['checksum']:
                conn.sendall(b'ERROR|Checksum mismatch\n')
                print(f"[ERROR] Checksum mismatch for {ch['name']}")
                return

            file_data.extend(chunk_data)
            progress = ((i + 1) / len(chunks_info)) * 100
            print(f"[DOWNLOAD] Progress: {progress:.1f}% ({i+1}/{len(chunks_info)} chunks)", end='\r')

        print()

        # Send file header with newline, then binary data
        conn.sendall(f'OK|{len(file_data)}\n'.encode())
        conn.sendall(bytes(file_data))

        print(f"[SUCCESS] ✅ Sent {filename} to client ({format_size(len(file_data))})")

    except Exception as e:
        print(f"[ERROR] Download failed: {e}")
        try:
            conn.send(f'ERROR|{e}\n'.encode())
        except:
            pass

def retrieve_chunk(chunk_name, nodes):
    """Retrieve chunk from any available datanode - FIXED HEADER PARSING"""
    for node_name in nodes:
        if node_name not in DATANODES:
            continue

        host, port = DATANODES[node_name]

        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(RETRIEVE_CONNECT_TIMEOUT)
            s.connect((host, port))

            # Send GET header with newline
            s.sendall(f'GET|{chunk_name}\n'.encode())

            # Read header up to newline - BUFFERED READ
            header_bytes = b''
            max_header_size = 1024  # Headers should be small
           
            while b'\n' not in header_bytes and len(header_bytes) < max_header_size:
                part = s.recv(512)  # Read in small chunks to find newline quickly
                if not part:
                    break
                header_bytes += part

            if not header_bytes or b'\n' not in header_bytes:
                print(f"[WARN] No valid header from {node_name}")
                s.close()
                continue

            # Split header and any initial data
            header_line, _, initial_data = header_bytes.partition(b'\n')
           
            # Safely decode header (it should only contain ASCII)
            try:
                header_str = header_line.decode('ascii').strip()
            except UnicodeDecodeError:
                print(f"[WARN] Invalid header encoding from {node_name}: {header_line[:50]}")
                s.close()
                continue
           
            if not header_str.startswith('OK|'):
                print(f"[WARN] Datanode {node_name} error for {chunk_name}: {header_str}")
                s.close()
                continue

            # Parse size from header
            try:
                parts = header_str.split('|')
                if len(parts) != 2:
                    print(f"[WARN] Invalid header format from {node_name}: {header_str}")
                    s.close()
                    continue
                   
                size = int(parts[1])
            except (ValueError, IndexError) as e:
                print(f"[WARN] Cannot parse size from {node_name}: '{header_str}' - {e}")
                s.close()
                continue

            # Receive exactly 'size' bytes
            data = bytearray()
           
            # Add any initial data that came with header (but only up to size)
            if initial_data:
                to_add = min(len(initial_data), size)
                data.extend(initial_data[:to_add])
           
            # Receive remaining data
            while len(data) < size:
                remaining = size - len(data)
                chunk_size = min(RECV_BUFFER_SIZE, remaining)
                part = s.recv(chunk_size)
                if not part:
                    break
                data.extend(part)

            s.close()

            if len(data) == size:
                print(f"[RETRIEVE] ✅ Got {chunk_name} from {node_name} ({format_size(size)})")
                return bytes(data)
            else:
                print(f"[WARN] Incomplete chunk from {node_name} ({len(data)}/{size})")
                continue

        except socket.timeout:
            print(f"[WARN] Timeout retrieving {chunk_name} from {node_name}")
            try:
                s.close()
            except:
                pass
        except Exception as e:
            print(f"[WARN] Failed to retrieve {chunk_name} from {node_name}: {e}")
            try:
                s.close()
            except:
                pass

    return None

def handle_delete(conn, filename):
    """Handle file deletion"""
    try:
        with metadata_lock:
            with open(METADATA_FILE, 'r+') as f:
                metadata = json.load(f)

                if filename not in metadata:
                    conn.sendall(b'ERROR|File not found\n')
                    return

                file_info = metadata[filename]

                for ch in file_info['chunks']:
                    for node_name in ch['nodes']:
                        try:
                            host, port = DATANODES[node_name]
                            s = socket.create_connection((host, port), timeout=5)
                            s.sendall(f'DELETE|{ch["name"]}\n'.encode())
                            s.recv(1024)
                            s.close()
                        except:
                            pass

                del metadata[filename]
                f.seek(0)
                f.truncate()
                json.dump(metadata, f, indent=4)

        conn.sendall(b'DELETED\n')
        print(f"[INFO] Deleted file: {filename}")

    except Exception as e:
        conn.sendall(f'ERROR|{e}\n'.encode())

def heartbeat_listener():
    """Listen for heartbeat messages from datanodes"""
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind((NAMENODE_HOST, HEARTBEAT_PORT))
    s.listen(50)
    print(f"[INFO] Heartbeat listener on {NAMENODE_HOST}:{HEARTBEAT_PORT}")

    while True:
        try:
            conn, addr = s.accept()
            data = conn.recv(1024).decode().strip()

            if data in node_health:
                with health_lock:
                    node_health[data]['last_heartbeat'] = time.time()
                    node_health[data]['status'] = 'Healthy'
                print(f"[HEARTBEAT] ✓ {data}")
            else:
                print(f"[WARN] Unknown heartbeat from {addr}")

            conn.close()
        except Exception as e:
            print(f"[ERROR] heartbeat_listener: {e}")

def heartbeat_monitor():
    """Monitor datanode health"""
    while True:
        time.sleep(HEARTBEAT_INTERVAL)

        os.system('clear' if os.name != 'nt' else 'cls')
        print("=" * 60)
        print(" " * 15 + "DataNode Health Monitor")
        print("=" * 60)

        with health_lock:
            for node, info in node_health.items():
                elapsed = time.time() - info['last_heartbeat']

                if elapsed > HEARTBEAT_TIMEOUT:
                    info['status'] = 'Dead'

                symbol = "✓" if info['status'] == 'Healthy' else "✗"
                color = '\033[92m' if info['status'] == 'Healthy' else '\033[91m'
                reset = '\033[0m'

                print(f"{color}{symbol} {node:<12}{reset} | {info['status']:<8} | Last: {elapsed:.1f}s ago")

        print("=" * 60)

def secondary_namenode_checkpoint():
    """Periodically checkpoint metadata"""
    while True:
        time.sleep(CHECKPOINT_INTERVAL)
        try:
            with metadata_lock:
                if os.path.exists(METADATA_FILE):
                    shutil.copy(METADATA_FILE, FSIMAGE_PATH)
            print(f"\n[CHECKPOINT] ✅ Metadata saved to {FSIMAGE_PATH}")
        except Exception as e:
            print(f"[ERROR] Checkpoint failed: {e}")

def replica_healer():
    """Automatically heal under-replicated chunks"""
    while True:
        time.sleep(REPLICA_SWEEP_INTERVAL)

        try:
            with metadata_lock:
                with open(METADATA_FILE, 'r') as f:
                    metadata = json.load(f)

            changed = False

            for filename, info in metadata.items():
                for ch in info.get('chunks', []):
                    nodes = ch.get('nodes', [])

                    if len(nodes) < REPLICATION_FACTOR:
                        with health_lock:
                            available = [n for n, h in node_health.items()
                                       if h['status'] == 'Healthy' and n not in nodes]

                        if not available:
                            continue

                        target = available[0]
                        chunk_data = retrieve_chunk(ch['name'], nodes)

                        if not chunk_data:
                            continue

                        try:
                            host, port = DATANODES[target]
                            s = socket.create_connection((host, port), timeout=STORE_CONNECT_TIMEOUT)
                            s.sendall(f'STORE|{ch["name"]}|{len(chunk_data)}\n'.encode())
                            time.sleep(SEND_THROTTLE_SLEEP)
                            s.sendall(chunk_data)
                            ack = s.recv(1024).decode(errors='ignore').strip()
                            s.close()

                            if ack == 'STORED':
                                nodes.append(target)
                                ch['nodes'] = nodes
                                ch['replicated'] = len(nodes) >= REPLICATION_FACTOR
                                changed = True
                                print(f"\n[HEAL] ✅ Replicated {ch['name']} to {target}")
                        except Exception as e:
                            print(f"\n[ERROR] Healing failed: {e}")

            if changed:
                with metadata_lock:
                    with open(METADATA_FILE, 'w') as f:
                        json.dump(metadata, f, indent=4)

        except Exception as e:
            print(f"[ERROR] replica_healer: {e}")

def namenode_listener():
    """Main namenode server"""
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind((NAMENODE_HOST, NAMENODE_PORT))
    s.listen(20)
    print(f"[INFO] Namenode listening on {NAMENODE_HOST}:{NAMENODE_PORT}")

    while True:
        try:
            conn, addr = s.accept()
            threading.Thread(target=handle_client, args=(conn, addr), daemon=True).start()
        except Exception as e:
            print(f"[ERROR] Accept failed: {e}")

if __name__ == '__main__':
    print("=" * 60)
    print(" " * 15 + "Mini HDFS Namenode")
    print("=" * 60)
    print(f"[INFO] Starting on {NAMENODE_HOST}:{NAMENODE_PORT}")
    print(f"[INFO] Chunk size: {format_size(CHUNK_SIZE)}")
    print(f"[INFO] Replication factor: {REPLICATION_FACTOR}")
    print("=" * 60)

    threading.Thread(target=heartbeat_listener, daemon=True).start()
    threading.Thread(target=heartbeat_monitor, daemon=True).start()
    threading.Thread(target=secondary_namenode_checkpoint, daemon=True).start()
    threading.Thread(target=replica_healer, daemon=True).start()

    time.sleep(1)
    namenode_listener()
