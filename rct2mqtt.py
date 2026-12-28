#!/usr/bin/env python3
"""
rct2mqtt.py - Standalone reader for RCT power storage systems -> MQTT.

Replaces the rctclient Python package entirely: implements the device
protocol (TCP port 8899, escaped frames with CRC16-CCITT) using only the
Python standard library. No pip packages, no virtualenv required.

Design goals (fixes for the old bash/rctclient setup):
  * Hard timeouts on connect, read and publish  -> no endless hangs
  * Single instance lock (flock)                -> no cron pile-ups / 100% CPU
  * Duplicate object ID removed
  * Per-value error handling: one failed value never aborts the run
  * Failed values are NOT published (old script published empty strings)
  * Timestamped log output for cron/log files

Usage:  rct2mqtt.py           (configuration via environment variables)
Cron:   * * * * * /path/to/rct2mqtt.sh
"""

import fcntl
import os
import socket
import struct
import subprocess
import sys
import time
from datetime import datetime

# --------------------------------------------------------------------------
# Configuration (all values come from environment variables; see README.md
# or rct2mqtt.env.example). Secrets must NEVER be hardcoded in the source.
# --------------------------------------------------------------------------
def _env(name: str, default: str = None) -> str:
    """Read an environment variable, exiting with a clear error if missing."""
    value = os.environ.get(name)
    if value is None or value == "":
        if default is not None:
            return default
        print(f"ERROR: required environment variable {name} is not set "
              "(see rct2mqtt.env.example)", file=sys.stderr)
        sys.exit(1)
    return value


RCT_HOST = _env("RCT_HOST")                # IP/hostname of the RCT device
RCT_PORT = _env("RCT_PORT", "8899")        # RCT TCP port (default 8899)

MQTT_HOST = _env("MQTT_HOST")              # IP/hostname of the MQTT broker
MQTT_USER = _env("MQTT_USER", "mqtt")      # MQTT username
MQTT_PASS = _env("MQTT_PASS")              # MQTT password (required, secret)
MQTT_TOPIC_PREFIX = _env("MQTT_TOPIC_PREFIX", "solar")

CONNECT_TIMEOUT = 5.0    # seconds to establish TCP connection
RESPONSE_TIMEOUT = 5.0   # seconds to wait for a device response
PUBLISH_TIMEOUT = 10.0   # seconds per mosquitto_pub call
RETRIES = 2              # attempts per object ID

# Object IDs read from the device (all FLOAT, big-endian).
OBJECTS = [
    (0x959930BF, "battery.soc",                          "%"),   # State of charge
    (0xB55BA2CE, "g_sync.u_sg_avg[0]",                   "V"),   # Solar generator A voltage
    (0xB0041187, "g_sync.u_sg_avg[1]",                   "V"),   # Solar generator B voltage
    (0xDB11855B, "dc_conv.dc_conv_struct[0].p_dc_lp",    "W"),   # Solar generator A power
    (0xCB5D21B,  "dc_conv.dc_conv_struct[1].p_dc_lp",    "W"),   # Solar generator B power
    (0xDB2D69AE, "g_sync.p_ac_sum_lp",                   "W"),   # AC power
    (0xA7FA5C5D, "power_mng.u_acc_mix_lp",               "V"),   # Battery voltage
    (0x8B9FF008, "battery.soc_target",                   "%"),   # Target SOC
    (0x400F015B, "g_sync.p_acc_lp",                      "W"),   # Battery power
    (0x4BC0F974, "buf_v_control.power_reduction_max_solar", "Wp"),  # Solar plant peak power
    (0x902AFAFB, "battery.temperature",                  "\u00b0C"),  # Battery temperature
    (0x1AC87AA0, "g_sync.p_ac_load_sum_lp",              "W"),   # Household load power
    (0x91617C58, "g_sync.p_ac_grid_sum_lp",              "W"),   # Total grid power
    (0x2AE703F2, "energy.e_dc_day[0]",                   "Wh"),  # Solar A day energy
    (0xFBF3CE97, "energy.e_dc_day[1]",                   "Wh"),  # Solar B day energy
    (0x3C87C4F5, "energy.e_grid_feed_day",               "Wh"),  # Day energy grid feed-in
    (0x867DEF7D, "energy.e_grid_load_day",               "Wh"),  # Day energy grid load
    (0x2F3C1D7D, "energy.e_load_day",                    "Wh"),  # Household day energy
    (0x81AE960B, "energy.e_dc_month[0]",                 "Wh"),  # Solar A month energy
    (0x7AB9B045, "energy.e_dc_month[1]",                 "Wh"),  # Solar B month energy
    (0x65B624AB, "energy.e_grid_feed_month",             "Wh"),  # Month energy grid feed-in
    (0x126ABC86, "energy.e_grid_load_month",             "Wh"),  # Month energy grid load
    (0xF0BE6429, "energy.e_load_month",                  "Wh"),  # Household month energy
]

LOCK_FILE = "/tmp/rct2mqtt.lock"

# --------------------------------------------------------------------------
# Protocol implementation (matches rctclient frame.py / utils.py)
# --------------------------------------------------------------------------
START_TOKEN = 0x2B  # '+'
ESCAPE_TOKEN = 0x2D  # '-'
CMD_READ = 0x01
CMD_RESPONSE = 0x05
CMD_LONG_RESPONSE = 0x06
FRAME_TYPE_STANDARD = 4


def crc16(data: bytes) -> int:
    """CRC16-CCITT (poly 0x1021, init 0xFFFF), odd length padded with 0."""
    crc = 0xFFFF
    buf = bytearray(data)
    if len(buf) & 1:
        buf.append(0)
    for byte in buf:
        crc ^= byte << 8
        for _ in range(8):
            crc <<= 1
            if crc & 0x10000:
                crc = (crc & 0xFFFF) ^ 0x1021
    return crc


def make_read_frame(object_id: int) -> bytes:
    """Build the escaped wire frame for a READ request."""
    body = bytearray()
    body.append(CMD_READ)
    body.append(FRAME_TYPE_STANDARD)  # length field = frame type + payload len (0 for READ)
    body += struct.pack(">I", object_id)
    body += struct.pack(">H", crc16(bytes(body)))
    out = bytearray([START_TOKEN])
    for b in body:
        if b in (START_TOKEN, ESCAPE_TOKEN):
            out.append(ESCAPE_TOKEN)
        out.append(b)
    return bytes(out)


class ProtocolError(Exception):
    pass


def unescape(data: bytes):
    """Remove protocol escape tokens. Returns (frame, still_escaping)."""
    frame = bytearray()
    escaping = False
    for b in data:
        if escaping:
            escaping = False
            frame.append(b)
        elif b == ESCAPE_TOKEN:
            escaping = True
        else:
            frame.append(b)
    return frame, escaping


def parse_response(raw: bytes, expected_id: int) -> float:
    """Unescape, validate and decode a single response frame to float."""
    if not raw or raw[0] != START_TOKEN:
        raise ProtocolError("response does not start with '+'")

    frame, _ = unescape(raw[1:])

    if len(frame) < 1 + 1 + 4 + 2:
        raise ProtocolError("response too short")

    cmd = frame[0]
    if cmd not in (CMD_RESPONSE, CMD_LONG_RESPONSE):
        raise ProtocolError(f"unexpected command 0x{cmd:02X}")

    # frame layout WITHOUT start token: cmd(1) length(1) id(4) payload(N) crc(2)
    data_len = frame[1] - FRAME_TYPE_STANDARD  # payload length
    if len(frame) != 1 + 1 + 4 + data_len + 2:
        raise ProtocolError("frame length inconsistent")

    oid = struct.unpack(">I", frame[2:6])[0]
    if oid != expected_id:
        raise ProtocolError(f"response ID 0x{oid:08X} != expected 0x{expected_id:08X}")

    payload = bytes(frame[6:6 + data_len])
    recv_crc = struct.unpack(">H", frame[-2:])[0]
    calc_crc = crc16(bytes(frame[:-2]))
    if recv_crc != calc_crc:
        raise ProtocolError(f"CRC mismatch: got 0x{recv_crc:04X}, calc 0x{calc_crc:04X}")

    if data_len != 4:
        raise ProtocolError(f"expected 4-byte FLOAT payload, got {data_len}")

    return struct.unpack(">f", payload)[0]


def read_value(object_id: int) -> float:
    """Connect to the device, read one object, return decoded float."""
    last_exc = None
    for attempt in range(1, RETRIES + 1):
        sock = None
        try:
            sock = socket.create_connection((RCT_HOST, RCT_PORT), timeout=CONNECT_TIMEOUT)
            sock.sendall(make_read_frame(object_id))

            # collect one complete frame with an overall deadline
            deadline = time.monotonic() + RESPONSE_TIMEOUT
            buf = bytearray()
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise ProtocolError("timeout waiting for response")
                sock.settimeout(remaining)
                chunk = sock.recv(256)
                if not chunk:
                    raise ProtocolError("connection closed by device")  # prevents busy-loops
                buf += chunk
                # discard anything before the start token
                if buf and buf[0] != START_TOKEN:
                    try:
                        del buf[:buf.index(START_TOKEN)]
                    except ValueError:
                        buf.clear()
                        continue
                # complete once we have unescaped cmd+len+id (+ payload + crc)?
                if len(buf) >= 8:
                    frame, _ = unescape(bytes(buf[1:]))
                    if len(frame) >= 6:
                        expected = 1 + 1 + 4 + (frame[1] - FRAME_TYPE_STANDARD) + 2
                        if len(frame) >= expected:
                            break
            return parse_response(bytes(buf), object_id)
        except (OSError, ProtocolError) as exc:
            last_exc = exc
            log(f"WARN  0x{object_id:08X} attempt {attempt}/{RETRIES}: {exc}")
            time.sleep(0.5)
        finally:
            if sock is not None:
                try:
                    sock.close()
                except OSError:
                    pass
    raise ProtocolError(f"giving up: {last_exc}")


# --------------------------------------------------------------------------
# MQTT publishing
# --------------------------------------------------------------------------
def publish(topic: str, value: str) -> bool:
    try:
        subprocess.run(
            ["mosquitto_pub", "-h", MQTT_HOST, "-u", MQTT_USER, "-P", MQTT_PASS,
             "-t", topic, "-m", value],
            timeout=PUBLISH_TIMEOUT,
            check=True,
            capture_output=True,
        )
        return True
    except (subprocess.SubprocessError, OSError) as exc:
        log(f"ERROR publish {topic}: {exc}")
        return False


def log(msg: str) -> None:
    print(f"{datetime.now():%Y-%m-%d %H:%M:%S} {msg}", flush=True)


# --------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------
def main() -> int:
    # single-instance lock: if a previous run is still alive, exit quietly
    lock_fd = open(LOCK_FILE, "w")
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        log("SKIP  another rct2mqtt instance is already running")
        return 0

    try:
        lock_fd.write(str(os.getpid()))
        lock_fd.flush()

        ok = 0
        failed = []
        for object_id, name, _unit in OBJECTS:
            try:
                value = read_value(object_id)
            except ProtocolError as exc:
                log(f"ERROR 0x{object_id:08X} ({name}): {exc}")
                failed.append(name)
                continue

            topic = f"{MQTT_TOPIC_PREFIX}/{object_id:08X}"
            text = f"{value:.2f}"
            if publish(topic, text):
                ok += 1
                log(f"OK    {topic} = {text}")
            else:
                failed.append(name)

        log(f"DONE  {ok}/{len(OBJECTS)} values published"
            + (f", failed: {', '.join(failed)}" if failed else ""))
        return 1 if failed else 0
    finally:
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_UN)
            lock_fd.close()
        except OSError:
            pass


if __name__ == "__main__":
    sys.exit(main())
