#!/usr/bin/env python3
"""Fake XRoboToolkit Unity client for testing OrinVideoSender without a headset.

Speaks the sender's wire protocol:
  control channel (client -> sender :13579):
    [4B BE total_len][4B LE cmd_len][cmd][4B LE data_len][data]
    OPEN_CAMERA data: 0xCA 0xFE, ver=1,
      7 x int32 LE (width, height, fps, bitrate, enableMvHevc, renderMode, port),
      compact strings (1B len + bytes): camera type, receiver ip
  video channel (sender -> this script :recv_port):
    per frame: [4B BE size][H264 access unit]

Usage: python3 fake_vr_client.py [sender_ip] [sender_port] [seconds]
"""
import socket
import struct
import sys
import time

SENDER_IP = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1"
SENDER_PORT = int(sys.argv[2]) if len(sys.argv) > 2 else 13579
DURATION = float(sys.argv[3]) if len(sys.argv) > 3 else 6.0
RECV_PORT = 15000
WIDTH, HEIGHT, FPS, BITRATE = 2560, 720, 30, 4000000


def compact_str(s: str) -> bytes:
    b = s.encode()
    return bytes([len(b)]) + b


def build_command(cmd: str, data: bytes) -> bytes:
    body = struct.pack("<i", len(cmd)) + cmd.encode()
    body += struct.pack("<i", len(data)) + data
    return struct.pack(">I", len(body)) + body


def open_camera_payload(recv_ip: str) -> bytes:
    data = bytes([0xCA, 0xFE, 0x01])
    data += struct.pack("<7i", WIDTH, HEIGHT, FPS, BITRATE, 0, 0, RECV_PORT)
    data += compact_str("ZED") + compact_str(recv_ip)
    return data


def main():
    # Video receiver socket (the sender connects back to us)
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("0.0.0.0", RECV_PORT))
    srv.listen(1)
    srv.settimeout(10)

    # Control connection
    ctrl = socket.create_connection((SENDER_IP, SENDER_PORT), timeout=5)
    recv_ip = ctrl.getsockname()[0]
    ctrl.sendall(build_command("OPEN_CAMERA", open_camera_payload(recv_ip)))
    print(f"OPEN_CAMERA sent (recv={recv_ip}:{RECV_PORT}, "
          f"{WIDTH}x{HEIGHT}@{FPS}, {BITRATE}bps)")

    conn, addr = srv.accept()
    conn.settimeout(5)
    print(f"video connection from {addr}")

    frames, total = 0, 0
    first_frame = b""
    t0 = time.time()
    buf = b""
    try:
        while time.time() - t0 < DURATION:
            while len(buf) < 4:
                buf += conn.recv(65536)
            size = struct.unpack(">I", buf[:4])[0]
            buf = buf[4:]
            while len(buf) < size:
                buf += conn.recv(65536)
            frame, buf = buf[:size], buf[size:]
            if frames == 0:
                first_frame = frame[:8]
            frames += 1
            total += size
    except socket.timeout:
        print("timeout waiting for frames")

    dt = time.time() - t0
    print(f"frames={frames} bytes={total} in {dt:.1f}s "
          f"({frames/dt:.1f} fps, {total*8/dt/1e6:.2f} Mbps)")
    print(f"first frame starts with: {first_frame.hex()} "
          f"(annex-b start code expected: 00000001)")

    ctrl.sendall(build_command("CLOSE_CAMERA", b""))
    print("CLOSE_CAMERA sent")
    time.sleep(0.5)
    ctrl.close()
    conn.close()
    srv.close()
    return 0 if frames > 0 else 1


if __name__ == "__main__":
    sys.exit(main())
