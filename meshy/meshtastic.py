"""Meshtastic-specific helpers: dedupe, decryption, and packet decoding."""
from __future__ import annotations

import base64
import hashlib
import logging
import os
import sqlite3
import time
from dataclasses import dataclass
from typing import Callable, Optional

from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
from meshtastic.protobuf import mesh_pb2, portnums_pb2, telemetry_pb2

logger = logging.getLogger("meshy.meshtastic")


# =====================
# Configuration
# =====================
CHANNEL_KEYS = {
    "LongFast": os.getenv('KEY_LONGFAST', 'AQ=='),
    "ConnNet": os.getenv('KEY_CONNNET', 'AQ=='),
    "Skynet": os.getenv('KEY_SKYNET', 'AQ=='),
    "default": os.getenv('KEY_DEFAULT', 'AQ=='),
}

FALLBACK_KEYS = [
    os.getenv('KEY_DEFAULT', 'AQ=='),
    os.getenv('KEY_LONGFAST', 'AQ=='),
    os.getenv('KEY_CONNNET', 'AQ=='),
]

DEDUP_TTL = float(os.getenv("DEDUP_TTL", "90"))   # seconds
DEDUP_MAX = int(os.getenv("DEDUP_MAX", "20000"))   # max keys before cleanup

DB_FILE = os.getenv('DB_FILE', 'mesh_nodes.db')

_seen_packets: dict[str, float] = {}


def _dedupe_cleanup(now: float) -> None:
    if len(_seen_packets) <= DEDUP_MAX:
        return
    cutoff = sorted(_seen_packets.values())[int(0.75 * len(_seen_packets))]
    for key, timestamp in list(_seen_packets.items()):
        if timestamp <= cutoff:
            _seen_packets.pop(key, None)


def seen_recently(key: str) -> bool:
    now = time.monotonic()
    last = _seen_packets.get(key)
    if last is not None and (now - last) < DEDUP_TTL:
        return True
    _seen_packets[key] = now
    if len(_seen_packets) > DEDUP_MAX:
        _dedupe_cleanup(now)
    return False


def payload_sig(payload: bytes | None) -> str:
    if not payload:
        return "nosig"
    return hashlib.blake2b(payload, digest_size=8).hexdigest()


def get_channel_key(channel_name: str) -> str:
    return CHANNEL_KEYS.get(channel_name, CHANNEL_KEYS["default"])


def get_node_display_name(node_id: str) -> str:
    info = get_node_info(node_id)
    if info:
        short_name = info.get('short_name')
        long_name = info.get('long_name')
        if short_name and long_name:
            return f"({short_name}) {long_name} [{node_id}]"
        if long_name:
            return f"{long_name} [{node_id}]"
        if short_name:
            return f"{short_name} [{node_id}]"
    return node_id


def is_meshtastic_topic(topic: str) -> bool:
    return topic.startswith("msh/")


def extract_channel_from_topic(topic: str) -> Optional[str]:
    parts = topic.split('/')
    if len(parts) >= 6 and parts[4] == 'e':
        return parts[5]
    return None


def decrypt_packet(mp: mesh_pb2.MeshPacket, key: str, verbose: bool = False) -> Optional[mesh_pb2.Data]:
    try:
        key_bytes = base64.b64decode(key.encode('ascii'))
        if len(key_bytes) < 16:
            key_bytes = key_bytes + bytes(16 - len(key_bytes))
        if verbose:
            logger.debug("Using key (padded): %s", key_bytes.hex())
        nonce = getattr(mp, "id").to_bytes(8, "little") + getattr(mp, "from").to_bytes(8, "little")
        cipher = Cipher(algorithms.AES(key_bytes), modes.CTR(nonce), backend=default_backend())
        decryptor = cipher.decryptor()
        decrypted_bytes = decryptor.update(getattr(mp, "encrypted")) + decryptor.finalize()
        data = mesh_pb2.Data()
        data.ParseFromString(decrypted_bytes)
        return data
    except Exception as exc:
        if verbose:
            logger.debug("Decryption error: %s", exc)
        return None


@dataclass(slots=True)
class Handlers:
    schedule_discord: Callable[[str, str, str, str, Optional[str]], None]
    update_node_info: Callable[[str, Optional[str], Optional[str], Optional[str], Optional[str]], None]
    update_node_position: Callable[[str, Optional[float], Optional[float], Optional[int]], None]
    update_node_telemetry: Callable[[str, Optional[int], Optional[float], Optional[float], Optional[float]], None]


def process_packet(
    topic: str,
    message_packet: mesh_pb2.MeshPacket,
    *,
    handlers: Handlers,
    allow_non_text: bool,
) -> None:
    channel_name = extract_channel_from_topic(topic)
    if not channel_name:
        return

    from_node_hex = getattr(message_packet, 'from', 0)
    to_node_val = getattr(message_packet, 'to', 0xffffffff)
    from_node = f"!{from_node_hex:08x}"
    to_node = f"!{to_node_val:08x}" if to_node_val != 0xffffffff else None

    pre_key = f"{channel_name}:{getattr(message_packet,'id',0)}:{from_node_hex}"
    if seen_recently(pre_key):
        return

    print(f"\n{'='*50}")
    print(f"topic: {topic}")
    print(f"channel: {channel_name}")
    print(f"from: {from_node}")
    if to_node:
        print(f"to: {to_node}")
    print(f"encrypted: {message_packet.HasField('encrypted')}")

    decoded_mp = mesh_pb2.MeshPacket()
    decoded_mp.CopyFrom(message_packet)
    decoded_data = None

    if message_packet.HasField("encrypted"):
        if channel_name in CHANNEL_KEYS:
            key = get_channel_key(channel_name)
            print(f"Trying channel-specific key for '{channel_name}'")
            decoded_data = decrypt_packet(decoded_mp, key, verbose=False)
            if decoded_data is not None:
                print(f"SUCCESS: Decrypted with channel-specific key for {channel_name}")

        if decoded_data is None and channel_name not in CHANNEL_KEYS:
            key = get_channel_key("default")
            decoded_data = decrypt_packet(decoded_mp, key, verbose=False)
            if decoded_data is not None:
                print("SUCCESS: Decrypted with default key")

        if decoded_data is None:
            print("Trying fallback keys...")
            for key in FALLBACK_KEYS:
                decoded_data = decrypt_packet(decoded_mp, key)
                if decoded_data is not None:
                    print(f"SUCCESS: Decrypted with fallback key {key}")
                    break

        if decoded_data is None:
            print("payload: failed to decrypt with all keys")
            return
        decoded_mp.decoded.CopyFrom(decoded_data)
        portnum = decoded_data.portnum
        payload = decoded_data.payload

        post_key = f"{channel_name}:{getattr(message_packet,'id',0)}:{from_node_hex}:{portnum}:{payload_sig(payload)}"
        if seen_recently(post_key):
            return

        if portnum == portnums_pb2.PortNum.TEXT_MESSAGE_APP:
            try:
                text_message = payload.decode('utf-8')
                print(f"📝 Text Message: {text_message}")
                handlers.schedule_discord(channel_name, "text", text_message, from_node, to_node)
            except Exception:
                print(f"📝 Text Message (raw): {payload.hex()}")

        elif portnum == portnums_pb2.PortNum.POSITION_APP:
            try:
                pos = mesh_pb2.Position()
                pos.ParseFromString(payload)
                lat = pos.latitude_i * 1e-7 if pos.latitude_i != 0 else None
                lon = pos.longitude_i * 1e-7 if pos.longitude_i != 0 else None
                alt = pos.altitude if pos.altitude != 0 else None
                if lat is not None and lon is not None:
                    handlers.update_node_position(from_node, lat, lon, alt)
                content = f"lat={lat}, lon={lon}, alt={alt}m"
                print(f"📍 Position: {content}")
                if allow_non_text:
                    handlers.schedule_discord(channel_name, "position", content, from_node, None)
            except Exception:
                print(f"📍 Position (raw): {payload.hex()}")

        elif portnum == portnums_pb2.PortNum.NODEINFO_APP:
            try:
                node_info = mesh_pb2.User()
                node_info.ParseFromString(payload)
                handlers.update_node_info(
                    from_node,
                    node_info.long_name or None,
                    node_info.short_name or None,
                    getattr(node_info, 'hw_model', None),
                    getattr(node_info, 'firmware_version', None),
                )
                content = f"{node_info.long_name} ({node_info.short_name}) - {node_info.id}"
                print(f"🏷️  Node Info: {content}")
                if allow_non_text:
                    handlers.schedule_discord(channel_name, "node_info", content, from_node, None)
            except Exception:
                print(f"🏷️  Node Info (raw): {payload.hex()}")

        elif portnum == portnums_pb2.PortNum.TELEMETRY_APP:
            try:
                telemetry = telemetry_pb2.Telemetry()
                telemetry.ParseFromString(payload)
                content = ""
                if telemetry.HasField("device_metrics"):
                    dm = telemetry.device_metrics
                    handlers.update_node_telemetry(
                        from_node,
                        battery_level=dm.battery_level if dm.battery_level > 0 else None,
                        voltage=dm.voltage if dm.voltage > 0 else None,
                        channel_utilization=getattr(dm, 'channel_utilization', None),
                        air_util_tx=getattr(dm, 'air_util_tx', None),
                    )
                    content = f"battery={dm.battery_level}%, voltage={dm.voltage}V"
                    print(f"📊 Device Telemetry: {content}")
                elif telemetry.HasField("environment_metrics"):
                    em = telemetry.environment_metrics
                    content = f"temp={em.temperature}°C, humidity={em.relative_humidity}%, pressure={em.barometric_pressure}hPa"
                    print(f"🌡️  Environment: {content}")
                else:
                    content = f"Raw data: {payload.hex()}"
                    print(f"📊 Telemetry (raw): {payload.hex()}")
                if content and allow_non_text:
                    handlers.schedule_discord(channel_name, "telemetry", content, from_node, None)
            except Exception:
                print(f"📊 Telemetry (raw): {payload.hex()}")

        else:
            content = f"Raw data: {payload.hex()}"
            print(f"❓ Unknown Message Type ({portnum}): {payload.hex()}")
            if allow_non_text:
                handlers.schedule_discord(channel_name, f"type_{portnum}", content, from_node, None)
    else:
        print("Packet had no encrypted payload; nothing to decode")

    print("=" * 50)


# =====================
# Database helpers
# =====================


def init_database() -> None:
    conn = sqlite3.connect(DB_FILE)
    cursor = conn.cursor()
    cursor.execute(
        '''
        CREATE TABLE IF NOT EXISTS nodes (
            node_id TEXT PRIMARY KEY,
            long_name TEXT,
            short_name TEXT,
            hardware_model TEXT,
            firmware_version TEXT,
            last_seen DATETIME DEFAULT CURRENT_TIMESTAMP,
            last_position_lat REAL,
            last_position_lon REAL,
            last_position_alt INTEGER,
            battery_level INTEGER,
            voltage REAL,
            channel_utilization REAL,
            air_util_tx REAL
        )
        '''
    )
    conn.commit()
    conn.close()


def update_node_info(node_id, long_name=None, short_name=None, hardware_model=None, firmware_version=None):
    conn = sqlite3.connect(DB_FILE)
    cursor = conn.cursor()
    cursor.execute("SELECT node_id FROM nodes WHERE node_id = ?", (node_id,))
    exists = cursor.fetchone()
    if exists:
        update_fields = []
        values = []
        if long_name is not None:
            update_fields.append("long_name = ?")
            values.append(long_name)
        if short_name is not None:
            update_fields.append("short_name = ?")
            values.append(short_name)
        if hardware_model is not None:
            update_fields.append("hardware_model = ?")
            values.append(hardware_model)
        if firmware_version is not None:
            update_fields.append("firmware_version = ?")
            values.append(firmware_version)
        update_fields.append("last_seen = CURRENT_TIMESTAMP")
        values.append(node_id)
        if update_fields:
            cursor.execute(f"UPDATE nodes SET {', '.join(update_fields)} WHERE node_id = ?", values)
    else:
        cursor.execute(
            '''INSERT INTO nodes (node_id, long_name, short_name, hardware_model, firmware_version)
               VALUES (?, ?, ?, ?, ?)''',
            (node_id, long_name, short_name, hardware_model, firmware_version)
        )
    conn.commit()
    conn.close()


def update_node_position(node_id, lat, lon, alt):
    conn = sqlite3.connect(DB_FILE)
    cursor = conn.cursor()
    cursor.execute('INSERT OR IGNORE INTO nodes (node_id) VALUES (?)', (node_id,))
    cursor.execute(
        '''UPDATE nodes SET last_position_lat=?, last_position_lon=?, last_position_alt=?, last_seen=CURRENT_TIMESTAMP
           WHERE node_id=?''',
        (lat, lon, alt, node_id)
    )
    conn.commit()
    conn.close()


def update_node_telemetry(node_id, battery_level=None, voltage=None, channel_utilization=None, air_util_tx=None):
    conn = sqlite3.connect(DB_FILE)
    cursor = conn.cursor()
    cursor.execute('INSERT OR IGNORE INTO nodes (node_id) VALUES (?)', (node_id,))
    update_fields, values = [], []
    if battery_level is not None:
        update_fields.append("battery_level = ?")
        values.append(battery_level)
    if voltage is not None:
        update_fields.append("voltage = ?")
        values.append(voltage)
    if channel_utilization is not None:
        update_fields.append("channel_utilization = ?")
        values.append(channel_utilization)
    if air_util_tx is not None:
        update_fields.append("air_util_tx = ?")
        values.append(air_util_tx)
    update_fields.append("last_seen = CURRENT_TIMESTAMP")
    values.append(node_id)
    if update_fields:
        cursor.execute(f"UPDATE nodes SET {', '.join(update_fields)} WHERE node_id = ?", values)
    conn.commit()
    conn.close()


def get_node_info(node_id):
    conn = sqlite3.connect(DB_FILE)
    cursor = conn.cursor()
    cursor.execute(
        '''SELECT long_name, short_name, hardware_model, firmware_version,
                  last_position_lat, last_position_lon, last_position_alt,
                  battery_level, voltage, channel_utilization, air_util_tx, last_seen
           FROM nodes WHERE node_id = ?''',
        (node_id,)
    )
    result = cursor.fetchone()
    conn.close()
    if result:
        return {
            'long_name': result[0], 'short_name': result[1], 'hardware_model': result[2], 'firmware_version': result[3],
            'last_position_lat': result[4], 'last_position_lon': result[5], 'last_position_alt': result[6],
            'battery_level': result[7], 'voltage': result[8], 'channel_utilization': result[9], 'air_util_tx': result[10],
            'last_seen': result[11]
        }
    return None
