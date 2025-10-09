# Meshtastic Discord Bridge (AI TEMP README)

A Discord bot that bridges Meshtastic mesh network messages to Discord channels, providing real-time mesh network monitoring and node management capabilities.

## Features

### 🌐 Mesh Network Integration
- **MQTT Connectivity**: Connects to Meshtastic MQTT brokers to receive mesh network messages
- **Multi-Channel Support**: Handles multiple mesh channels (LongFast, ConnNet, Skynet, etc.)
- **Message Decryption**: Automatically decrypts encrypted mesh packets using configured channel keys
- **Message Deduplication**: Prevents duplicate messages from appearing in Discord

### 💬 Discord Integration
- **Webhook Support**: Uses Discord webhooks for seamless message delivery with node avatars
- **Multi-Guild Support**: Can bridge messages to multiple Discord servers simultaneously
- **Channel Mapping**: Maps specific mesh channels to designated Discord channels
- **Rich Embeds**: Displays node information and status updates in formatted embeds

### 📊 Node Management
- **Node Database**: SQLite database tracks all known mesh nodes and their information
- **Real-time Updates**: Automatically updates node information from incoming packets
- **Position Tracking**: Records and displays node locations when available
- **Telemetry Monitoring**: Tracks battery levels, voltage, and network utilization

### 🔧 Bot Commands
- `/ping` - Check bot responsiveness
- `/mesh_status` - View MQTT connection status and configuration
- `/nodes` - List all known mesh nodes with their status
- `/node_info <node_id>` - Get detailed information about a specific node
- `/who <short_name>` - Look up a node by its short name
- `/toggle_non_text` - Toggle sending non-text messages (telemetry, positions, etc.)

## Installation

### Prerequisites
- Python 3.8 or higher
- Discord Bot Token
- Access to a Meshtastic MQTT broker

### Setup

1. **Clone the repository**
   ```bash
   git clone <your-repo-url>
   cd Meshy
   ```

2. **Install dependencies**
   ```bash
   pip install -r requirements.txt
   ```

3. **Configure environment variables**
   ```bash
   cp .env.example .env
   ```
   Edit `.env` with your configuration (see [Configuration](#configuration) section)

4. **Run the bot**
   ```bash
   python Meshy.py
   ```

## Configuration

### Discord Setup

1. **Create a Discord Bot**
   - Go to [Discord Developer Portal](https://discord.com/developers/applications)
   - Create a new application and bot
   - Copy the bot token to your `.env` file

2. **Invite Bot to Server**
   - Generate an invite link with the following permissions:
     - Send Messages
     - Manage Webhooks
     - Use Slash Commands
     - Read Message History

3. **Get Channel IDs**
   - Enable Developer Mode in Discord
   - Right-click on channels and copy their IDs

### Environment Variables

| Variable | Description | Required |
|----------|-------------|----------|
| `DISCORD_TOKEN` | Your Discord bot token | ✅ |
| `MAIN_GUILD_ID` | Primary Discord server ID | ✅ |
| `MAIN_*_CHANNEL_ID` | Channel IDs for different mesh channels | ✅ |
| `CTMESH_GUILD_ID` | Secondary Discord server ID | ❌ |
| `KEY_*` | Base64 encoded encryption keys for mesh channels | ✅ |
| `MQTT_BROKER` | MQTT broker hostname/IP | ✅ |
| `MQTT_PORT` | MQTT broker port (default: 1883) | ❌ |
| `MQTT_USER` | MQTT username (if required) | ❌ |
| `MQTT_PASS` | MQTT password (if required) | ❌ |
| `MQTT_TOPICS` | Comma-separated MQTT topics to subscribe to | ❌ |
| `DB_FILE` | SQLite database file path | ❌ |
| `SEND_NON_TEXT_MESSAGES` | Send telemetry/position updates (true/false) | ❌ |
| `AVATAR_PROVIDER` | Avatar service (dicebear/robohash/placeholder) | ❌ |

### Mesh Channel Configuration

The bot supports multiple mesh channels with individual encryption keys:

- **LongFast**: General purpose channel
- **ConnNet**: Connecticut mesh network
- **Skynet**: Specialized channel
- **Default**: Fallback channel

Each channel can be mapped to specific Discord channels per guild.

## Message Types

### 📝 Text Messages
- Direct user messages sent through the mesh network
- Displays with sender's name and avatar

### 📍 Position Updates
- GPS coordinates and altitude information
- Stored in database for tracking node locations

### 🏷️ Node Information
- Node names, hardware models, firmware versions
- Automatically updates node database

### 📊 Telemetry Data
- Battery levels and voltage information
- Channel utilization and air time statistics
- Environmental data (temperature, humidity, pressure)

## Database Schema

The bot maintains an SQLite database with the following structure:

```sql
CREATE TABLE nodes (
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
);
```

## Security Features

- **Message Deduplication**: Prevents spam and duplicate message processing
- **Encryption Support**: Handles AES-encrypted mesh packets
- **Key Fallback**: Tries multiple decryption keys for maximum compatibility
- **Webhook Token Management**: Automatically recreates webhooks when tokens are missing

## Troubleshooting

### Common Issues

1. **Bot not receiving messages**
   - Check MQTT broker connectivity
   - Verify topic subscriptions
   - Ensure encryption keys are correct

2. **Messages not appearing in Discord**
   - Verify channel mappings in configuration
   - Check webhook permissions
   - Review bot permissions in Discord

3. **Database errors**
   - Ensure write permissions in bot directory
   - Check SQLite database file integrity

### Logging

The bot provides detailed logging for troubleshooting:
- MQTT connection status
- Message decryption attempts
- Discord webhook operations
- Database operations

## Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Test thoroughly
5. Submit a pull request

## License

This project is open source. Please check the license file for details.

## Support

For support and questions:
- Open an issue on GitHub
- Check the troubleshooting section above
- Review the Meshtastic documentation for mesh network specifics

---

**Note**: This bot is designed for amateur radio and mesh networking enthusiasts. Ensure compliance with local regulations when operating mesh networks.