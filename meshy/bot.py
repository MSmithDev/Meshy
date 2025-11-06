import os
import logging
import asyncio
import threading
from typing import Optional

import aiohttp
import discord
import sqlite3
from datetime import datetime

from dotenv import load_dotenv

from . import meshtastic
from .mqtt import (
    BROKER,
    PORT,
    TOPICS,
    get_mqtt_client,
    set_non_text_supplier,
    set_schedule_callback,
    start_mqtt_client,
)

# =====================
# Configuration & setup
# =====================
load_dotenv()
TOKEN = os.getenv("DISCORD_TOKEN")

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

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("meshy.discord")

intents = discord.Intents.all()
bot = discord.Bot(intents=intents)

discord_loop: Optional[asyncio.AbstractEventLoop] = None
http_session: Optional[aiohttp.ClientSession] = None
channel_webhooks: dict[int, str] = {}


# =====================
# Runtime flags
# =====================

SEND_NON_TEXT_MESSAGES = os.getenv('SEND_NON_TEXT_MESSAGES', 'false').lower() in (
    '1', 'true', 'yes', 'y'
)


def is_non_text_enabled() -> bool:
    return SEND_NON_TEXT_MESSAGES


def toggle_non_text_enabled() -> bool:
    global SEND_NON_TEXT_MESSAGES
    SEND_NON_TEXT_MESSAGES = not SEND_NON_TEXT_MESSAGES
    return SEND_NON_TEXT_MESSAGES


set_non_text_supplier(is_non_text_enabled)


# =====================
# Discord helpers
# =====================

def get_discord_channels_for_mesh_channel(channel_name: str) -> list[int]:
    channels: list[int] = []
    for guild_id, guild_config in GUILD_CONFIGS.items():
        if not guild_id:
            continue
        if channel_name in guild_config:
            ch_id = guild_config[channel_name]
            if ch_id:
                channels.append(ch_id)
        elif channel_name == "default" and "default" in guild_config and guild_config["default"]:
            channels.append(guild_config["default"])
    return channels


def generate_avatar_url(node_id: str) -> str:
    seed = (node_id or "mesh").lstrip("!")
    provider = os.getenv("AVATAR_PROVIDER", "dicebear").lower()

    if provider == "dicebear":
        return f"https://api.dicebear.com/7.x/identicon/png?seed={seed}&size=128"

    if provider == "robohash":
        return f"https://robohash.org/{seed}.png?size=128x128&set=set1"

    node_hash = hash(seed) & 0xFFFFFF
    color = f"{node_hash:06x}"
    return f"https://via.placeholder.com/128x128/{color}/ffffff.png?text={seed[-4:]}"


async def get_or_create_webhook_url(channel_id: int) -> Optional[str]:
    if channel_id in channel_webhooks:
        return channel_webhooks[channel_id]

    channel = bot.get_channel(channel_id)
    if not channel:
        logger.error(f"Channel {channel_id} not found")
        return None

    try:
        existing = None
        for webhook in await channel.webhooks():
            if webhook.name == "Mesh Network Bridge":
                existing = webhook
                break

        if existing and existing.token is None:
            try:
                await existing.delete(reason="Recreating webhook to obtain token")
            except Exception as exc:
                logger.warning(f"Couldn't delete tokenless webhook {existing.id}: {exc}")
            existing = None

        if not existing:
            new_webhook = await channel.create_webhook(
                name="Mesh Network Bridge",
                reason="For posting mesh network messages with node names",
            )
            channel_webhooks[channel_id] = new_webhook.url
            return new_webhook.url

        if existing.token:
            channel_webhooks[channel_id] = existing.url
            return existing.url

        new_webhook = await channel.create_webhook(
            name="Mesh Network Bridge",
            reason="Recreating webhook with token",
        )
        channel_webhooks[channel_id] = new_webhook.url
        return new_webhook.url
    except Exception as exc:
        logger.error(f"Error ensuring webhook for channel {channel_id}: {exc}")
        return None


async def send_to_discord(channel_name: str, message_type: str, content: str, from_node: str, to_node: Optional[str] = None) -> None:
    channels = get_discord_channels_for_mesh_channel(channel_name)
    if not channels:
        logger.warning(f"No Discord channels configured for mesh channel '{channel_name}'")
        return

    non_text_enabled = is_non_text_enabled()
    if message_type != "text" and not non_text_enabled:
        return

    from_display = meshtastic.get_node_display_name(from_node)
    to_display = meshtastic.get_node_display_name(to_node) if to_node else None

    if message_type == "text":
        message_content = f"@{to_display}: {content}" if to_display else content
    elif non_text_enabled:
        if message_type == "node_info":
            message_content = f"🏷️ Node info updated: {content}"
        elif message_type == "position":
            message_content = f"📍 Position update: {content}"
        elif message_type == "telemetry":
            message_content = f"📊 Telemetry: {content}"
        else:
            message_content = f"❔ {message_type}: {content}"
    else:
        return

    avatar_url = generate_avatar_url(from_node)

    for channel_id in channels:
        sent = False
        webhook_url = await get_or_create_webhook_url(channel_id)
        if webhook_url and http_session:
            try:
                webhook = discord.Webhook.from_url(webhook_url, session=http_session)
                await webhook.send(content=message_content, username=from_display, avatar_url=avatar_url)
                sent = True
            except Exception as exc:
                logger.error(f"Webhook send failed on channel {channel_id}: {exc}")
                try:
                    await webhook.send(content=message_content, username=from_display)
                    sent = True
                except Exception as retry_exc:
                    logger.error(f"Webhook resend failed on channel {channel_id} (no avatar): {retry_exc}")

        if sent:
            continue

        channel = bot.get_channel(channel_id)
        if channel is None:
            logger.error(f"Fallback channel {channel_id} not found")
            continue
        try:
            if message_type == "text":
                await channel.send(f"**{from_display}**: {content}")
            else:
                await channel.send(f"**{from_display}**: {message_content}")
        except Exception as exc:
            logger.error(f"Fallback channel send failed on {channel_id}: {exc}")


def schedule_discord_message(channel_name: str, message_type: str, content: str, from_node: str, to_node: Optional[str] = None) -> None:
    if discord_loop is None or discord_loop.is_closed():
        logger.debug("Discord loop not ready; dropping message %s", message_type)
        return
    try:
        asyncio.run_coroutine_threadsafe(
            send_to_discord(channel_name, message_type, content, from_node, to_node),
            discord_loop,
        )
    except Exception as exc:
        logger.error(f"Error scheduling Discord message: {exc}")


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

    meshtastic.init_database()
    print("Database initialized")

    mqtt_thread = threading.Thread(target=start_mqtt_client, daemon=True)
    mqtt_thread.start()
    print("MQTT client thread started")


@bot.slash_command(name="ping", description="Check if the bot is responsive")
async def ping(ctx: discord.ApplicationContext):
    await ctx.respond("Pong! 🏓")


@bot.slash_command(name="mesh_status", description="Check MQTT connection status")
async def mesh_status(ctx: discord.ApplicationContext):
    client = get_mqtt_client()
    if client and client.is_connected():
        embed = discord.Embed(title="🟢 Mesh Status", description="MQTT client is connected and listening", color=0x00ff00)
        embed.add_field(name="Broker", value=f"{BROKER}:{PORT}", inline=True)
        embed.add_field(name="Topics", value=", ".join(TOPICS), inline=True)
        embed.add_field(name="Channels", value=", ".join(meshtastic.CHANNEL_KEYS.keys()), inline=True)
        embed.add_field(name="Non-Text Messages", value="✅ Enabled" if is_non_text_enabled() else "❌ Disabled", inline=True)
    else:
        embed = discord.Embed(title="🔴 Mesh Status", description="MQTT client is disconnected", color=0xff0000)
    await ctx.respond(embed=embed)


@bot.slash_command(name="toggle_non_text", description="Toggle sending non-text messages to Discord")
async def toggle_non_text(ctx: discord.ApplicationContext):
    enabled = toggle_non_text_enabled()
    status = "✅ Enabled" if enabled else "❌ Disabled"
    color = 0x00ff00 if enabled else 0xff6600
    embed = discord.Embed(title="⚙️ Setting Updated", description=f"Non-text messages are now **{status}**", color=color)
    if enabled:
        embed.add_field(name="What's enabled:", value="📍 Position reports\n🏷️ Node info updates\n📊 Telemetry data\n❓ Other message types", inline=False)
    else:
        embed.add_field(name="What's disabled:", value="Only 📝 text messages will be sent to Discord", inline=False)
    await ctx.respond(embed=embed)


@bot.slash_command(name="nodes", description="Show all known mesh nodes")
async def nodes(ctx: discord.ApplicationContext):
    conn = sqlite3.connect(meshtastic.DB_FILE)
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

    for index in range(0, len(node_list), 10):
        chunk = node_list[index:index+10]
        field_name = f"Nodes {index+1}-{min(index+10, len(node_list))}" if len(node_list) > 10 else "Nodes"
        embed.add_field(name=field_name, value="\n\n".join(chunk), inline=True)

    embed.set_footer(text=f"Showing {len(results)} most recent nodes")
    await ctx.respond(embed=embed)


@bot.slash_command(name="node_info", description="Get detailed info about a specific node")
async def node_info_cmd(ctx: discord.ApplicationContext, node_id: str):
    node_info = meshtastic.get_node_info(node_id)
    if not node_info:
        await ctx.respond(f"Node `{node_id}` not found in database.")
        return

    embed = discord.Embed(title="🏷️ Node Information", color=0x0099ff, timestamp=datetime.now())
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
    conn = sqlite3.connect(meshtastic.DB_FILE)
    cursor = conn.cursor()

    if identifier.startswith('!') and len(identifier) == 9:
        cursor.execute('''
            SELECT node_id, long_name, short_name, last_seen, battery_level, voltage, hardware_model
            FROM nodes
            WHERE node_id = ?
            ORDER BY last_seen DESC
        ''', (identifier,))
        search_type = "node ID"
        search_value = identifier
    else:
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
        node_id, long_name, short_name, last_seen, battery, voltage, hardware = results[0]

        embed = discord.Embed(title="🔍 Node Lookup", color=0x0099ff, timestamp=datetime.now())
        display_name = long_name or short_name or node_id
        embed.add_field(name="Name", value=display_name, inline=True)
        embed.add_field(name="Short Name", value=f"`{short_name}`" if short_name else "None", inline=True)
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
        embed = discord.Embed(title=f"🔍 Multiple nodes found with {search_type} `{search_value}`", color=0xffaa00, timestamp=datetime.now())

        node_list = []
        for node_id, long_name, short_name, last_seen, battery, voltage, hardware in results:
            display_name = long_name or short_name or node_id
            battery_info = f" 🔋{battery}%" if battery is not None else ""
            node_list.append(f"**{display_name}**\n`{node_id}`{battery_info}")

        embed.add_field(name="Matching Nodes", value="\n\n".join(node_list), inline=False)
        embed.set_footer(text="Use /node_info <node_id> for full details")

    await ctx.respond(embed=embed)


# =====================
# Entrypoint & shutdown
# =====================

def _close_http_session() -> None:
    global http_session
    if http_session and not http_session.closed:
        try:
            asyncio.run(http_session.close())
        except RuntimeError:
            loop = asyncio.new_event_loop()
            loop.run_until_complete(http_session.close())
            loop.close()
        http_session = None


def run_bot() -> None:
    if not TOKEN:
        raise RuntimeError("DISCORD_TOKEN is not set in the environment")

    set_schedule_callback(schedule_discord_message)
    try:
        bot.run(TOKEN)
    except KeyboardInterrupt:
        print("Bot stopping...")
    finally:
        set_schedule_callback(None)
        client = get_mqtt_client()
        if client:
            try:
                client.disconnect()
            except Exception:
                pass
        _close_http_session()
        global discord_loop
        discord_loop = None
