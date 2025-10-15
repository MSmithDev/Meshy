import os
import logging
import threading
import asyncio
import base64
import sqlite3
from datetime import datetime
import time
import hashlib

import discord
from discord.ext import commands
from dotenv import load_dotenv
import paho.mqtt.client as mqtt
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
from cryptography.hazmat.backends import default_backend
from meshtastic.protobuf import mqtt_pb2, mesh_pb2, portnums_pb2, telemetry_pb2
import aiohttp

# =====================
# Load configuration
# =====================
load_dotenv()
TOKEN = os.getenv("DISCORD_TOKEN")

# Guild configs (IDs as ints). If any are blank in .env they become 0 and are ignored.
GUILD_CONFIGS = {
    int(os.getenv('MAIN_GUILD_ID', '0')): {
        "LongFast": int(os.getenv('MAIN_LONGFAST_CHANNEL_ID', '0')),
        "ConnNet": int(os.getenv('MAIN_CONNNET_CHANNEL_ID', '0')),
        "Skynet": int(os.getenv('MAIN_SKYNET_CHANNEL_ID', '0')),
        "default": int(os.getenv('MAIN_DEFAULT_CHANNEL_ID', '0')),
    },
    int(os.getenv('CTMESH_GUILD_ID', '0')): {
        "LongFast": int(os.getenv('CTMESH_LONGFAST_CHANNEL_ID', '0')),
        "ConnNet": int(os.getenv('CTMESH_CONNNET_CHANNEL_ID', '0')),
        "default": int(os.getenv('CTMESH_DEFAULT_CHANNEL_ID', '0')),
    },
}

# MQTT configuration (from .env)
BROKER = os.getenv('MQTT_BROKER', '127.0.0.1')
USER = os.getenv('MQTT_USER', '')
PASS = os.getenv('MQTT_PASS', '')
PORT = int(os.getenv('MQTT_PORT', '1883'))
TOPICS = [t.strip() for t in os.getenv('MQTT_TOPICS', 'msh/US/CT/#').split(',') if t.strip()]

# Only send text to Discord by default; toggle at runtime with /toggle_non_text
SEND_NON_TEXT_MESSAGES = os.getenv('SEND_NON_TEXT_MESSAGES', 'false').lower() in ('1','true','yes','y')

# Channel keys (base64). Defaults provided for safety; override in .env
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

# =====================
# Logging
# =====================
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("mesh-discord-bridge")

# =====================
# Discord bot setup
# =====================
intents = discord.Intents.all()
bot = discord.Bot(intents=intents)

# Globals for cross-thread use
mqtt_client = None
discord_loop = None
http_session: aiohttp.ClientSession | None = None

# Cache: channel_id -> webhook_url (with token)
channel_webhooks: dict[int, str] = {}

# SQLite file
DB_FILE = os.getenv('DB_FILE', 'mesh_nodes.db')

# =====================
# Dedupe helpers
# =====================
DEDUP_TTL = float(os.getenv("DEDUP_TTL", "90"))   # seconds
DEDUP_MAX = int(os.getenv("DEDUP_MAX", "20000"))   # max keys before cleanup
_seen_packets: dict[str, float] = {}

def _dedupe_cleanup(now: float):
    if len(_seen_packets) <= DEDUP_MAX:
        return
    # Drop oldest ~25%
    cutoff = sorted(_seen_packets.values())[int(0.75 * len(_seen_packets))]
    for k, ts in list(_seen_packets.items()):
        if ts <= cutoff:
            _seen_packets.pop(k, None)

def seen_recently(key: str) -> bool:
    now = time.monotonic()
    last = _seen_packets.get(key)
    if last is not None and (now - last) < DEDUP_TTL:
        return True
    _seen_packets[key] = now
    if len(_seen_packets) > DEDUP_MAX:
        _dedupe_cleanup(now)
    return False

def payload_sig(b: bytes | None) -> str:
    if not b:
        return "nosig"
    return hashlib.blake2b(b, digest_size=8).hexdigest()

# =====================
# Helpers
# =====================

def get_channel_key(channel_name: str) -> str:
    return CHANNEL_KEYS.get(channel_name, CHANNEL_KEYS["default"])


def get_discord_channels_for_mesh_channel(channel_name: str) -> list[int]:
    """
    Only deliver to guilds that explicitly mapped this mesh channel.
    Do NOT fall back to the guild's 'default' for named channels like 'Skynet'.
    """
    channels: list[int] = []
    for guild_id, guild_config in GUILD_CONFIGS.items():
        if not guild_id:
            continue
        # Deliver only if explicitly configured for that guild
        if channel_name in guild_config:
            ch_id = guild_config[channel_name]
            if ch_id:
                channels.append(ch_id)
        # Special-case: allow an explicit mesh channel literally named "default"
        elif channel_name == "default" and "default" in guild_config and guild_config["default"]:
            channels.append(guild_config["default"])
    return channels


def is_channel_allowed_in_guild(channel_name: str, guild_id: int) -> bool:
    guild_config = GUILD_CONFIGS.get(guild_id, {})
    return channel_name in guild_config or "default" in guild_config


# =====================
# Database
# =====================

def init_database():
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


def get_node_display_name(node_id: str) -> str:
    info = get_node_info(node_id)
    if info:
        sn, ln = info['short_name'], info['long_name']
        if sn and ln:
            return f"({sn}) {ln} [{node_id}]"
        if ln:
            return f"{ln} [{node_id}]"
        if sn:
            return f"{sn} [{node_id}]"
    return node_id


# =====================
# Webhooks (token-safe)
# =====================
async def get_or_create_webhook_url(channel_id: int) -> str | None:
    """Return a usable webhook URL (includes token). Recreate if existing webhook has no token."""
    if channel_id in channel_webhooks:
        return channel_webhooks[channel_id]

    channel = bot.get_channel(channel_id)
    if not channel:
        logger.error(f"Channel {channel_id} not found")
        return None

    try:
        existing = None
        for wh in await channel.webhooks():
            if wh.name == "Mesh Network Bridge":
                existing = wh
                break

        # If found but token missing, delete and recreate
        if existing and (existing.token is None):
            try:
                await existing.delete(reason="Recreating webhook to obtain token")
            except Exception as e:
                logger.warning(f"Couldn't delete tokenless webhook {existing.id}: {e}")
            existing = None

        if not existing:
            new_wh = await channel.create_webhook(
                name="Mesh Network Bridge",
                reason="For posting mesh network messages with node names",
            )
            channel_webhooks[channel_id] = new_wh.url
            return new_wh.url
        else:
            if existing.token:  # safe to use
                channel_webhooks[channel_id] = existing.url
                return existing.url
            # Safety net (shouldn't hit due to delete above)
            new_wh = await channel.create_webhook(
                name="Mesh Network Bridge",
                reason="Recreating webhook with token",
            )
            channel_webhooks[channel_id] = new_wh.url
            return new_wh.url

    except Exception as e:
        logger.error(f"Error ensuring webhook for channel {channel_id}: {e}")
        return None


def generate_avatar_url(node_id: str) -> str:
    """
    Deterministic PNG avatar URL for a node.
    Provider is selectable via AVATAR_PROVIDER in .env: dicebear | robohash | placeholder
    """
    seed = (node_id or "mesh").lstrip("!")
    provider = os.getenv("AVATAR_PROVIDER", "dicebear").lower()

    if provider == "dicebear":
        return f"https://api.dicebear.com/7.x/identicon/png?seed={seed}&size=128"

    if provider == "robohash":
        return f"https://robohash.org/{seed}.png?size=128x128&set=set1"

    node_hash = hash(seed) & 0xFFFFFF
    color = f"{node_hash:06x}"
    return f"https://via.placeholder.com/128x128/{color}/ffffff.png?text={seed[-4:]}"


def extract_channel_from_topic(topic: str) -> str | None:
    parts = topic.split('/')
    if len(parts) >= 6 and parts[4] == 'e':
        return parts[5]
    return None


# =====================
# Crypto / Decryption
# =====================

def decrypt_packet(mp: mesh_pb2.MeshPacket, key: str, verbose: bool = False) -> mesh_pb2.Data | None:
    try:
        key_bytes = base64.b64decode(key.encode('ascii'))
        if len(key_bytes) < 16:
            key_bytes = key_bytes + bytes(16 - len(key_bytes))
        if verbose:
            print(f"Using key (padded): {key_bytes.hex()}")
        nonce = getattr(mp, "id").to_bytes(8, "little") + getattr(mp, "from").to_bytes(8, "little")
        cipher = Cipher(algorithms.AES(key_bytes), modes.CTR(nonce), backend=default_backend())
        decryptor = cipher.decryptor()
        decrypted_bytes = decryptor.update(getattr(mp, "encrypted")) + decryptor.finalize()
        data = mesh_pb2.Data()
        data.ParseFromString(decrypted_bytes)
        return data
    except Exception as e:
        if verbose:
            print(f"Decryption error: {e}")
        return None


# =====================
# Discord sending
# =====================
async def send_to_discord(channel_name: str, message_type: str, content: str, from_node: str, to_node: str | None = None):
    try:
        channel_ids = get_discord_channels_for_mesh_channel(channel_name)
        if not channel_ids:
            logger.warning(f"No Discord channels configured for mesh channel '{channel_name}' (no cross-guild fallback)")
            return

        from_display = get_node_display_name(from_node)
        to_display = get_node_display_name(to_node) if to_node else None

        if message_type == "text":
            message_content = f"@{to_display}: {content}" if to_node else content
        elif SEND_NON_TEXT_MESSAGES:
            if message_type == "node_info":
                message_content = f"🏷️ Node info updated: {content}"
            elif message_type == "position":
                message_content = f"📍 Position update: {content}"
            elif message_type == "telemetry":
                message_content = f"📊 Telemetry: {content}"
            else:
                message_content = f"❔ {message_type}: {content}"
        else:
            if message_type != "text":
                return
            message_content = content

        avatar_url = generate_avatar_url(from_node)

        for channel_id in channel_ids:
            sent = False
            webhook_url = await get_or_create_webhook_url(channel_id)
            if webhook_url and http_session:
                try:
                    wh = discord.Webhook.from_url(webhook_url, session=http_session)
                    await wh.send(content=message_content, username=from_display, avatar_url=avatar_url)
                    sent = True
                except Exception as e:
                    logger.error(f"Webhook send failed on channel {channel_id}: {e}")
                    # Retry once without avatar
                    try:
                        await wh.send(content=message_content, username=from_display)
                        sent = True
                    except Exception as e2:
                        logger.error(f"Webhook resend failed on channel {channel_id} (no avatar): {e2}")

            if not sent:
                # Fallback to direct channel send
                ch = bot.get_channel(channel_id)
                if ch:
                    try:
                        if message_type == "text":
                            await ch.send(f"**{from_display}**: {content}")
                        else:
                            await ch.send(f"**{from_display}**: {message_content}")
                    except Exception as e:
                        logger.error(f"Fallback channel send failed on {channel_id}: {e}")

    except Exception as e:
        logger.error(f"Error sending to Discord: {e}")


def schedule_discord_message(channel_name, message_type, content, from_node, to_node=None):
    if discord_loop and not discord_loop.is_closed():
        try:
            asyncio.run_coroutine_threadsafe(
                send_to_discord(channel_name, message_type, content, from_node, to_node),
                discord_loop,
            )
        except Exception as e:
            logger.error(f"Error scheduling Discord message: {e}")


# =====================
# MQTT callbacks
# =====================

def on_connect(client, userdata, flags, rc):
    if rc == 0:
        print("Connected to MQTT broker!")
        for topic in TOPICS:
            client.subscribe(topic, qos=0)  # QoS 0 to reduce duplicates
            print(f"Subscribed to topic: {topic}")
    else:
        print(f"Failed to connect to MQTT broker. Return code: {rc}")


def on_message(client, userdata, msg):
    try:
        # Skip retained messages (historical replays)
        if getattr(msg, "retain", False):
            logger.info(f"Skipping retained MQTT message on {msg.topic}")
            return

        service_envelope = mqtt_pb2.ServiceEnvelope()
        service_envelope.ParseFromString(msg.payload)
        message_packet = service_envelope.packet

        topic = msg.topic
        channel_name = extract_channel_from_topic(topic)
        if not channel_name:
            return

        from_node_hex = getattr(message_packet, 'from', 0)
        to_node_val   = getattr(message_packet, 'to', 0xffffffff)
        from_node = f"!{from_node_hex:08x}"
        to_node = f"!{to_node_val:08x}" if to_node_val != 0xffffffff else None

        # Early de-dupe BEFORE decrypt (id + from + channel)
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
            # Try channel-specific key
            if channel_name in CHANNEL_KEYS:
                key = get_channel_key(channel_name)
                print(f"Trying channel-specific key for '{channel_name}'")
                decoded_data = decrypt_packet(decoded_mp, key, verbose=False)
                if decoded_data is not None:
                    print(f"SUCCESS: Decrypted with channel-specific key for {channel_name}")

            # Try default if no channel-specific key (kept for completeness)
            if decoded_data is None and channel_name not in CHANNEL_KEYS:
                key = get_channel_key("default")
                decoded_data = decrypt_packet(decoded_mp, key, verbose=False)
                if decoded_data is not None:
                    print("SUCCESS: Decrypted with default key")

            # Try all fallbacks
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
            else:
                decoded_mp.decoded.CopyFrom(decoded_data)
                portnum = decoded_data.portnum
                payload = decoded_data.payload

                # Strong dedupe AFTER decrypt (id + from + channel + port + payload sig)
                post_key = f"{channel_name}:{getattr(message_packet,'id',0)}:{from_node_hex}:{portnum}:{payload_sig(payload)}"
                if seen_recently(post_key):
                    return

                if portnum == portnums_pb2.PortNum.TEXT_MESSAGE_APP:
                    try:
                        text_message = payload.decode('utf-8')
                        print(f"📝 Text Message: {text_message}")
                        schedule_discord_message(channel_name, "text", text_message, from_node, to_node)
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
                            update_node_position(from_node, lat, lon, alt)
                        content = f"lat={lat}, lon={lon}, alt={alt}m"
                        print(f"📍 Position: {content}")
                        if SEND_NON_TEXT_MESSAGES:
                            schedule_discord_message(channel_name, "position", content, from_node)
                    except Exception:
                        print(f"📍 Position (raw): {payload.hex()}")

                elif portnum == portnums_pb2.PortNum.NODEINFO_APP:
                    try:
                        node_info = mesh_pb2.User()
                        node_info.ParseFromString(payload)
                        update_node_info(
                            from_node,
                            node_info.long_name or None,
                            node_info.short_name or None,
                            getattr(node_info, 'hw_model', None),
                            getattr(node_info, 'firmware_version', None),
                        )
                        content = f"{node_info.long_name} ({node_info.short_name}) - {node_info.id}"
                        print(f"🏷️  Node Info: {content}")
                        if SEND_NON_TEXT_MESSAGES:
                            schedule_discord_message(channel_name, "node_info", content, from_node)
                    except Exception:
                        print(f"🏷️  Node Info (raw): {payload.hex()}")

                elif portnum == portnums_pb2.PortNum.TELEMETRY_APP:
                    try:
                        telemetry = telemetry_pb2.Telemetry()
                        telemetry.ParseFromString(payload)
                        content = ""
                        if telemetry.HasField("device_metrics"):
                            dm = telemetry.device_metrics
                            update_node_telemetry(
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
                        if content and SEND_NON_TEXT_MESSAGES:
                            schedule_discord_message(channel_name, "telemetry", content, from_node)
                    except Exception:
                        print(f"📊 Telemetry (raw): {payload.hex()}")

                else:
                    content = f"Raw data: {payload.hex()}"
                    print(f"❓ Unknown Message Type ({portnum}): {payload.hex()}")
                    if SEND_NON_TEXT_MESSAGES:
                        schedule_discord_message(channel_name, f"type_{portnum}", content, from_node)
        print("=" * 50)

    except Exception as e:
        print(f"Error processing message: {e}")


def start_mqtt_client():
    global mqtt_client
    mqtt_client = mqtt.Client()
    mqtt_client.on_connect = on_connect
    mqtt_client.on_message = on_message
    if USER:
        mqtt_client.username_pw_set(USER, PASS)
    try:
        mqtt_client.connect(BROKER, PORT, keepalive=60)
        print("MQTT client starting...")
        mqtt_client.loop_forever()
    except Exception as e:
        print(f"MQTT error: {e}")


# =====================
# Discord lifecycle & slash commands
# =====================
@bot.event
async def on_ready():
    global discord_loop, http_session
    discord_loop = asyncio.get_event_loop()
    if http_session is None:
        http_session = aiohttp.ClientSession()

    print(f'Logged in as {bot.user} ({bot.user.id})')
    print('------')
    print('Bot is ready!')

    init_database()
    print("Database initialized")

    mqtt_thread = threading.Thread(target=start_mqtt_client, daemon=True)
    mqtt_thread.start()
    print("MQTT client thread started")


@bot.slash_command(name="ping", description="Check if the bot is responsive")
async def ping(ctx: discord.ApplicationContext):
    await ctx.respond("Pong! 🏓")


@bot.slash_command(name="mesh_status", description="Check MQTT connection status")
async def mesh_status(ctx: discord.ApplicationContext):
    if mqtt_client and mqtt_client.is_connected():
        embed = discord.Embed(title="🟢 Mesh Status", description="MQTT client is connected and listening", color=0x00ff00)
        embed.add_field(name="Broker", value=f"{BROKER}:{PORT}", inline=True)
        embed.add_field(name="Topics", value=", ".join(TOPICS), inline=True)
        embed.add_field(name="Channels", value=", ".join(CHANNEL_KEYS.keys()), inline=True)
        embed.add_field(name="Non-Text Messages", value="✅ Enabled" if SEND_NON_TEXT_MESSAGES else "❌ Disabled", inline=True)
    else:
        embed = discord.Embed(title="🔴 Mesh Status", description="MQTT client is disconnected", color=0xff0000)
    await ctx.respond(embed=embed)


@bot.slash_command(name="toggle_non_text", description="Toggle sending non-text messages to Discord")
async def toggle_non_text(ctx: discord.ApplicationContext):
    global SEND_NON_TEXT_MESSAGES
    SEND_NON_TEXT_MESSAGES = not SEND_NON_TEXT_MESSAGES
    status = "✅ Enabled" if SEND_NON_TEXT_MESSAGES else "❌ Disabled"
    color = 0x00ff00 if SEND_NON_TEXT_MESSAGES else 0xff6600
    embed = discord.Embed(title="⚙️ Setting Updated", description=f"Non-text messages are now **{status}**", color=color)
    if SEND_NON_TEXT_MESSAGES:
        embed.add_field(name="What's enabled:", value="📍 Position reports\n🏷️ Node info updates\n📊 Telemetry data\n❓ Other message types", inline=False)
    else:
        embed.add_field(name="What's disabled:", value="Only 📝 text messages will be sent to Discord", inline=False)
    await ctx.respond(embed=embed)


@bot.slash_command(name="nodes", description="Show all known mesh nodes")
async def nodes(ctx: discord.ApplicationContext):
    conn = sqlite3.connect(DB_FILE)
    cursor = conn.cursor()
    cursor.execute('''
        SELECT node_id, long_name, short_name, last_seen, battery_level, voltage
        FROM nodes ORDER BY last_seen DESC LIMIT 20
    ''')
    results = cursor.fetchall()
    conn.close()

    if not results:
        await ctx.respond("No nodes found in database yet.")
        return

    embed = discord.Embed(title="🌐 Known Mesh Nodes", color=0x00ff00, timestamp=datetime.now())
    node_list = []
    for node_id, long_name, short_name, last_seen, battery, voltage in results:
        display_name = long_name or short_name or node_id
        battery_info = f" 🔋{battery}%" if battery is not None else ""
        voltage_info = f" ⚡{voltage:.1f}V" if voltage is not None else ""
        node_list.append(f"**{display_name}**\n`{node_id}`{battery_info}{voltage_info}")

    for i in range(0, len(node_list), 10):
        chunk = node_list[i:i+10]
        field_name = f"Nodes {i+1}-{min(i+10, len(node_list))}" if len(node_list) > 10 else "Nodes"
        embed.add_field(name=field_name, value="\n\n".join(chunk), inline=True)

    embed.set_footer(text=f"Showing {len(results)} most recent nodes")
    await ctx.respond(embed=embed)


@bot.slash_command(name="node_info", description="Get detailed info about a specific node")
async def node_info_cmd(ctx: discord.ApplicationContext, node_id: str):
    node_info = get_node_info(node_id)
    if not node_info:
        await ctx.respond(f"Node `{node_id}` not found in database.")
        return

    embed = discord.Embed(title=f"🏷️ Node Information", color=0x0099ff, timestamp=datetime.now())
    display_name = node_info['long_name'] or node_info['short_name'] or node_id
    embed.add_field(name="Name", value=display_name, inline=True)
    embed.add_field(name="Node ID", value=f"`{node_id}`", inline=True)
    embed.add_field(name="Last Seen", value=node_info['last_seen'] or "Unknown", inline=True)

    if node_info['hardware_model']:
        embed.add_field(name="Hardware", value=node_info['hardware_model'], inline=True)
    if node_info['firmware_version']:
        embed.add_field(name="Firmware", value=node_info['firmware_version'], inline=True)

    power_info = []
    if node_info['battery_level'] is not None:
        power_info.append(f"🔋 {node_info['battery_level']}%")
    if node_info['voltage'] is not None:
        power_info.append(f"⚡ {node_info['voltage']}V")
    if power_info:
        embed.add_field(name="Power", value=" | ".join(power_info), inline=True)

    if node_info['last_position_lat'] is not None and node_info['last_position_lon'] is not None:
        pos_text = f"📍 {node_info['last_position_lat']:.6f}, {node_info['last_position_lon']:.6f}"
        if node_info['last_position_alt'] is not None:
            pos_text += f"\n🏔️ {node_info['last_position_alt']}m"
        embed.add_field(name="Last Position", value=pos_text, inline=False)

    network_info = []
    if node_info['channel_utilization'] is not None:
        network_info.append(f"📡 Channel: {node_info['channel_utilization']}%")
    if node_info['air_util_tx'] is not None:
        network_info.append(f"📻 Air Util: {node_info['air_util_tx']}%")
    if network_info:
        embed.add_field(name="Network", value=" | ".join(network_info), inline=True)

    await ctx.respond(embed=embed)


@bot.slash_command(name="who", description="Look up a node by its short name or node ID")
async def who(ctx: discord.ApplicationContext, identifier: str):
    conn = sqlite3.connect(DB_FILE)
    cursor = conn.cursor()
    
    # Check if identifier looks like a node ID (starts with ! and is 9 characters)
    if identifier.startswith('!') and len(identifier) == 9:
        # Search by node ID
        cursor.execute('''
            SELECT node_id, long_name, short_name, last_seen, battery_level, voltage, hardware_model
            FROM nodes 
            WHERE node_id = ?
            ORDER BY last_seen DESC
        ''', (identifier,))
        search_type = "node ID"
        search_value = identifier
    else:
        # Search by short name (case-insensitive)
        cursor.execute('''
            SELECT node_id, long_name, short_name, last_seen, battery_level, voltage, hardware_model
            FROM nodes 
            WHERE LOWER(short_name) = LOWER(?) 
            ORDER BY last_seen DESC
        ''', (identifier,))
        search_type = "short name"
        search_value = identifier
    
    results = cursor.fetchall()
    conn.close()

    if not results:
        await ctx.respond(f"No node found with {search_type} `{search_value}`.")
        return

    if len(results) == 1:
        # Single result - show detailed info
        node_id, long_name, sname, last_seen, battery, voltage, hardware = results[0]
        
        embed = discord.Embed(title=f"🔍 Node Lookup", color=0x0099ff, timestamp=datetime.now())
        display_name = long_name or sname or node_id
        embed.add_field(name="Name", value=display_name, inline=True)
        embed.add_field(name="Short Name", value=f"`{sname}`" if sname else "None", inline=True)
        embed.add_field(name="Node ID", value=f"`{node_id}`", inline=True)
        embed.add_field(name="Last Seen", value=last_seen or "Unknown", inline=True)
        
        if hardware:
            embed.add_field(name="Hardware", value=hardware, inline=True)
        
        power_info = []
        if battery is not None:
            power_info.append(f"🔋 {battery}%")
        if voltage is not None:
            power_info.append(f"⚡ {voltage}V")
        if power_info:
            embed.add_field(name="Power", value=" | ".join(power_info), inline=True)
            
        embed.set_footer(text=f"Use /node_info {node_id} for full details")
        
    else:
        # Multiple results - show list
        embed = discord.Embed(title=f"🔍 Multiple nodes found with {search_type} `{search_value}`", color=0xffaa00, timestamp=datetime.now())
        
        node_list = []
        for node_id, long_name, sname, last_seen, battery, voltage, hardware in results:
            display_name = long_name or sname or node_id
            battery_info = f" 🔋{battery}%" if battery is not None else ""
            node_list.append(f"**{display_name}**\n`{node_id}`{battery_info}")
        
        embed.add_field(name="Matching Nodes", value="\n\n".join(node_list), inline=False)
        embed.set_footer(text="Use /node_info <node_id> for full details")

    await ctx.respond(embed=embed)


# =====================
# Entrypoint & shutdown
# =====================
if __name__ == "__main__":
    try:
        bot.run(TOKEN)
    except KeyboardInterrupt:
        print("Bot stopping...")
    finally:
        if mqtt_client:
            try:
                mqtt_client.disconnect()
            except Exception:
                pass
        if http_session and not http_session.closed:
            try:
                asyncio.run(http_session.close())
            except Exception:
                pass