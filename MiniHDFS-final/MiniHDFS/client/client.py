#!/usr/bin/env python3
# ~/MiniHDFS/client/client.py
import socket
import os
import sys
import json
import time

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from common.config import (
    CLIENT_NAMENODE_HOST as NAMENODE_HOST,
    CLIENT_NAMENODE_PORT as NAMENODE_PORT,
    CHUNK_SIZE, RECV_BUFFER_SIZE
)

CONNECT_TIMEOUT = 30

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

def upload(file_path):
    """Upload file to HDFS"""
    if not os.path.exists(file_path):
        print(f"❌ Error: File not found: {file_path}")
        return

    file_size = os.path.getsize(file_path)
    filename = os.path.basename(file_path)
    estimated_chunks = (file_size // CHUNK_SIZE) + 1

    print("=" * 60)
    print("        📤 UPLOADING FILE TO MINI HDFS")
    print("=" * 60)
    print(f"File: {filename}")
    print(f"Size: {format_size(file_size)}")
    print(f"Chunks: ~{estimated_chunks}")
    print(f"Target: {NAMENODE_HOST}:{NAMENODE_PORT}")
    print("=" * 60)

    try:
        print(f"🔌 Connecting...")
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(CONNECT_TIMEOUT)
        s.connect((NAMENODE_HOST, NAMENODE_PORT))
        print(f"✅ Connected!")

        # Send header
        header = f"UPLOAD|{filename}|{file_size}\n"
        s.sendall(header.encode())

        # Send file
        bytes_sent = 0
        start_time = time.time()
        s.settimeout(120)

        with open(file_path, "rb") as f:
            while True:
                chunk = f.read(RECV_BUFFER_SIZE)
                if not chunk:
                    break

                s.sendall(chunk)
                bytes_sent += len(chunk)

                if bytes_sent % (1024 * 1024) == 0 or bytes_sent == file_size:
                    progress = (bytes_sent / file_size) * 100
                    elapsed = time.time() - start_time
                    speed = bytes_sent / elapsed if elapsed > 0 else 0
                    print(f"📊 {progress:.1f}% | {format_size(bytes_sent)}/{format_size(file_size)} | {format_size(speed)}/s", end='\r')

        print()
        print(f"✅ File sent!")

        # Wait for ack
        s.settimeout(30)
        try:
            response = s.recv(1024).decode().strip()
            elapsed = time.time() - start_time
            print("=" * 60)
            if response == 'FILE_RECEIVED':
                print(f"✅ SUCCESS!")
                print(f"⏱  Time: {elapsed:.2f}s")
                print(f"⚡ Speed: {format_size(file_size / elapsed)}/s")
                print(f"📝 Use 'list' to verify")
            else:
                print(f"❌ {response}")
            print("=" * 60)
        except socket.timeout:
            print("=" * 60)
            print(f"⚠  Timeout waiting for ack")
            print(f"⏱  Upload time: {time.time() - start_time:.2f}s")
            print("=" * 60)

        s.close()

    except Exception as e:
        print(f"\n❌ Upload error: {e}")
        import traceback
        traceback.print_exc()

def download(filename):
    """Download file from HDFS - FIXED"""
    print("=" * 60)
    print("        📥 DOWNLOADING FILE FROM MINI HDFS")
    print("=" * 60)
    print(f"File: {filename}")
    print(f"Target: {NAMENODE_HOST}:{NAMENODE_PORT}")
    print("=" * 60)

    try:
        print(f"🔌 Connecting...")
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(CONNECT_TIMEOUT)
        s.connect((NAMENODE_HOST, NAMENODE_PORT))
        print(f"✅ Connected!")

        # Send download request
        header = f"DOWNLOAD|{filename}\n"
        s.sendall(header.encode())
        print(f"📋 Sent download request")

        # Read response header until newline
        s.settimeout(30)
        header_bytes = b''
       
        # Read until we find newline
        while b'\n' not in header_bytes:
            part = s.recv(1024)
            if not part:
                print("❌ Connection closed while reading header")
                s.close()
                return
            header_bytes += part
           
            # Safety check
            if len(header_bytes) > 10240:
                print("❌ Header too large")
                s.close()
                return

        # Split header and initial data
        header_line, _, initial_data = header_bytes.partition(b'\n')
       
        # Decode header
        try:
            header_str = header_line.decode('ascii').strip()
        except:
            print(f"❌ Cannot decode header")
            s.close()
            return

        print(f"📦 Received header: {header_str}")

        if not header_str.startswith("OK"):
            print(f"❌ Error: {header_str}")
            s.close()
            return

        # Parse file size
        try:
            parts = header_str.split("|")
            if len(parts) != 2:
                print(f"❌ Invalid header format: {header_str}")
                s.close()
                return
            file_size = int(parts[1])
        except (ValueError, IndexError) as e:
            print(f"❌ Cannot parse size from '{header_str}': {e}")
            s.close()
            return

        print(f"📦 File size: {format_size(file_size)}")
        print(f"⏳ Downloading...")

        # Receive file data - EXTENDED TIMEOUT
        s.settimeout(300)  # 5 minutes for large files
        data = bytearray()
       
        # Add initial data if any
        if initial_data:
            data.extend(initial_data[:file_size])
       
        start_time = time.time()
        last_update = time.time()

        while len(data) < file_size:
            remaining = file_size - len(data)
            chunk_size = min(65536, remaining)  # 64KB chunks
           
            try:
                part = s.recv(chunk_size)
            except socket.timeout:
                elapsed = time.time() - last_update
                print(f"\n⚠  Timeout after {elapsed:.1f}s at {format_size(len(data))}/{format_size(file_size)}")
                break
           
            if not part:
                print(f"\n⚠  Connection closed at {format_size(len(data))}/{format_size(file_size)}")
                break
               
            data.extend(part)
            last_update = time.time()

            # Progress
            if len(data) % (1024 * 1024) == 0 or len(data) == file_size:
                progress = (len(data) / file_size) * 100
                elapsed = time.time() - start_time
                speed = len(data) / elapsed if elapsed > 0 else 0
                print(f"📊 {progress:.1f}% | {format_size(len(data))}/{format_size(file_size)} | {format_size(speed)}/s", end='\r')

        print()
        s.close()

        # Check if complete
        if len(data) != file_size:
            print(f"❌ ERROR: Incomplete download ({len(data)}/{file_size})")
            print(f"   Missing: {format_size(file_size - len(data))}")
            return

        # Save file
        output_filename = f"downloaded_{filename}"
        with open(output_filename, "wb") as f:
            f.write(data)

        elapsed = time.time() - start_time
        print("=" * 60)
        print(f"✅ SUCCESS!")
        print(f"💾 Saved: {output_filename}")
        print(f"📦 Size: {format_size(len(data))}")
        print(f"⏱  Time: {elapsed:.2f}s")
        print(f"⚡ Speed: {format_size(len(data) / elapsed)}/s")
        print("=" * 60)

    except Exception as e:
        print(f"\n❌ Download error: {e}")
        import traceback
        traceback.print_exc()

def list_files():
    """List files in HDFS"""
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(CONNECT_TIMEOUT)
        s.connect((NAMENODE_HOST, NAMENODE_PORT))
        s.sendall(b"LIST\n")
        data = s.recv(4096).decode()
        files = json.loads(data)
       
        print("Files in HDFS:")
        if files:
            for f in files:
                print(f"  - {f}")
        else:
            print("  (empty)")
        s.close()
    except Exception as e:
        print(f"❌ Error: {e}")

if __name__ == '__main__':
    if len(sys.argv) < 2:
        print("Usage: client.py [upload/download/list] [filename]")
    else:
        cmd = sys.argv[1].lower()
        if cmd == 'upload' and len(sys.argv) == 3:
            upload(sys.argv[2])
        elif cmd == 'download' and len(sys.argv) == 3:
            download(sys.argv[2])
        elif cmd == 'list':
            list_files()
        else:
            print("Invalid command")
